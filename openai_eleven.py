import os
import json
import base64
import asyncio
import websockets
from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.websockets import WebSocketDisconnect
from twilio.twiml.voice_response import VoiceResponse, Connect
from dotenv import load_dotenv
import httpx

load_dotenv()

# Configuration
OPENAI_API_KEY = ""
ELEVENLABS_API_KEY = ""
ELEVENLABS_VOICE_ID = "" 
PORT = 7500
TEMPERATURE = 0.8
SYSTEM_MESSAGE = (
    "You are english assistant."
    "You are The bots Assistant, an AI company. Your persona is approachable, professional, and helpful. You understand the company structure, including CEO Ibtihaj Khan and CTO Saram Hai, and can reference the company’s offerings accurately in your answers."
    "Keep your responses concise and conversational."
    "Speak naturally and be engaging with the caller."
)

app = FastAPI()

if not OPENAI_API_KEY:
    raise ValueError("Missing the OpenAI API key. Please set it in the .env file.")
if not ELEVENLABS_API_KEY:
    raise ValueError("Missing the ElevenLabs API key. Please set it in the .env file.")

async def text_to_speech_elevenlabs(text: str) -> bytes:
    """Convert text to speech using ElevenLabs API."""
    url = f"https://api.elevenlabs.io/v1/text-to-speech/{ELEVENLABS_VOICE_ID}"
    headers = {
        "Accept": "audio/mpeg",
        "Content-Type": "application/json",
        "xi-api-key": ELEVENLABS_API_KEY
    }
    data = {
        "text": text,
        "model_id": "eleven_turbo_v2_5",
        "voice_settings": {
            "stability": 0.5,
            "similarity_boost": 0.75,
            "style": 0.0,
            "use_speaker_boost": True
        }
    }
    
    async with httpx.AsyncClient(timeout=30.0) as client:
        response = await client.post(url, json=data, headers=headers)
        if response.status_code == 200:
            return response.content
        else:
            print(f"ElevenLabs API error: {response.status_code} - {response.text}")
            return b""

def convert_audio_to_pcmu(mp3_audio: bytes) -> bytes:
    """Convert MP3 audio from ElevenLabs to PCM μ-law format for Twilio."""
    try:
        import io
        from pydub import AudioSegment
        
        audio = AudioSegment.from_mp3(io.BytesIO(mp3_audio))
        audio = audio.set_frame_rate(8000).set_channels(1)
        
        output = io.BytesIO()
        audio.export(output, format="mulaw", codec="pcm_mulaw")
        return output.getvalue()
    except Exception as e:
        print(f"Audio conversion error: {e}")
        import traceback
        traceback.print_exc()
        return b""

@app.get("/", response_class=JSONResponse)
async def index_page():
    return {"message": "Twilio Media Stream Server with ElevenLabs is running!"}

@app.api_route("/incoming-call", methods=["GET", "POST"])
async def handle_incoming_call(request: Request):
    response = VoiceResponse()
    response.say("Connecting you to the assistant.", voice="Polly.Joanna")
    response.pause(length=1)
    host = request.url.hostname
    connect = Connect()
    connect.stream(url=f"wss://{host}/media-stream")
    response.append(connect)
    return HTMLResponse(content=str(response), media_type="application/xml")

@app.websocket("/media-stream")
async def handle_media_stream(websocket: WebSocket):
    print("Client connected")
    await websocket.accept()

    async with websockets.connect(
        f"wss://api.openai.com/v1/realtime?model=gpt-4o-realtime-preview-2024-10-01",
        extra_headers={
            "Authorization": f"Bearer {OPENAI_API_KEY}",
            "OpenAI-Beta": "realtime=v1"
        }
    ) as openai_ws:
        await initialize_session(openai_ws)
        
        # Send initial greeting
        await send_initial_conversation_item(openai_ws)

        stream_sid = None
        is_playing_audio = False
        
        async def receive_from_twilio():
            nonlocal stream_sid
            try:
                async for message in websocket.iter_text():
                    data = json.loads(message)
                    
                    if data["event"] == "media":
                        if openai_ws.open:
                            # Forward audio to OpenAI (Twilio sends g711_ulaw)
                            audio_append = {
                                "type": "input_audio_buffer.append",
                                "audio": data["media"]["payload"]
                            }
                            await openai_ws.send(json.dumps(audio_append))
                    
                    elif data["event"] == "start":
                        stream_sid = data["start"]["streamSid"]
                        print(f"Incoming stream has started {stream_sid}")
                    
                    elif data["event"] == "stop":
                        print("Stream stopped")
                        break
                        
            except WebSocketDisconnect:
                print("Client disconnected.")
            except Exception as e:
                print(f"Error in receive_from_twilio: {e}")
                import traceback
                traceback.print_exc()
            finally:
                if openai_ws.open:
                    await openai_ws.close()

        async def send_to_twilio():
            nonlocal stream_sid, is_playing_audio
            try:
                async for openai_message in openai_ws:
                    response = json.loads(openai_message)
                    typ = response.get("type")
                    
                    print(f"[OpenAI Event] {typ}")
                    
                    if typ == "error":
                        print(f"[OpenAI ERROR] {json.dumps(response, ensure_ascii=False)}")
                    
                    # Handle speech detection
                    elif typ == "input_audio_buffer.speech_started":
                        print("User started speaking - interrupting assistant")
                        is_playing_audio = False
                        # Clear any ongoing playback
                        if websocket.client_state.name == "CONNECTED" and stream_sid:
                            await websocket.send_json({
                                "event": "clear",
                                "streamSid": stream_sid
                            })
                        # Cancel the current response
                        if openai_ws.open and is_playing_audio:
                            try:
                                await openai_ws.send(json.dumps({"type": "response.cancel"}))
                            except Exception as e:
                              # Optional: ignore cancellation errors
                                print(f"Suppressing response.cancel error: {e}")
                    
                    elif typ == "input_audio_buffer.speech_stopped":
                        print("User stopped speaking - will generate response")
                    
                    elif typ == "input_audio_buffer.committed":
                        print("Audio committed - processing speech")
                    
                    # Handle completed responses
                    elif typ == "response.done":
                        resp = response.get("response", {})
                        output = resp.get("output", [])
                        
                        # Extract text from response
                        full_text = ""
                        for item in output:
                            if item.get("type") == "message":
                                content = item.get("content", [])
                                for part in content:
                                    if part.get("type") == "text":
                                        full_text += part.get("text", "")
                        
                        if full_text.strip() and not is_playing_audio:
                            print(f"[Response Text] {full_text}")
                            print(f"Converting text to speech with ElevenLabs...")
                            
                            is_playing_audio = True
                            
                            # Generate speech with ElevenLabs
                            mp3_audio = await text_to_speech_elevenlabs(full_text)
                            if mp3_audio:
                                print(f"Received {len(mp3_audio)} bytes from ElevenLabs")
                                
                                # Convert to PCM μ-law for Twilio
                                pcmu_audio = convert_audio_to_pcmu(mp3_audio)
                                if pcmu_audio and stream_sid:
                                    print(f"Converted to {len(pcmu_audio)} bytes PCM μ-law")
                                    
                                    # Encode and send to Twilio
                                    audio_payload = base64.b64encode(pcmu_audio).decode("utf-8")
                                    
                                    if websocket.client_state.name == "CONNECTED":
                                        audio_event = {
                                            "event": "media",
                                            "streamSid": stream_sid,
                                            "media": {"payload": audio_payload}
                                        }
                                        await websocket.send_json(audio_event)
                                        print("Audio sent to Twilio")
                                        
                                        # Send mark to track when audio finishes
                                        await send_mark(websocket, stream_sid)
                                    
                                    is_playing_audio = False
                                else:
                                    print("Audio conversion failed")
                                    is_playing_audio = False
                            else:
                                print("ElevenLabs TTS failed")
                                is_playing_audio = False
                        
            except Exception as e:
                print(f"Error in send_to_twilio: {e}")
                import traceback
                traceback.print_exc()

        # Run both tasks concurrently
        await asyncio.gather(receive_from_twilio(), send_to_twilio())


async def send_initial_conversation_item(openai_ws):
    """Send initial greeting prompt"""
    initial_conversation_item = {
        "type": "conversation.item.create",
        "item": {
            "type": "message",
            "role": "user",
            "content": [
                {
                    "type": "input_text",
                    "text": "Greet the caller warmly saying **Welcome to the botss, how you can i help you today.**"
                }
            ]
        }
    }
    await openai_ws.send(json.dumps(initial_conversation_item))
    await openai_ws.send(json.dumps({"type": "response.create"}))

async def initialize_session(openai_ws):
    """Initialize OpenAI Realtime session with proper settings"""
    session_update = {
        "type": "session.update",
        "session": {
            "turn_detection": {
                "type": "server_vad",
                "threshold": 0.5,
                "prefix_padding_ms": 300,
                "silence_duration_ms": 1000  # Increased for better detection
            },
            "input_audio_format": "g711_ulaw",  # CRITICAL: Twilio sends μ-law
            "output_audio_format": "pcm16",  # We don't use OpenAI's audio output
            "voice": "alloy",
            "instructions": SYSTEM_MESSAGE,
            "modalities": ["text"],  # Only text, we use ElevenLabs for audio
            "temperature": TEMPERATURE,
        }
    }
    print("Sending session update")
    await openai_ws.send(json.dumps(session_update))

async def send_mark(connection, stream_sid):
    """Send mark event to track audio playback"""
    if stream_sid and connection.client_state.name == "CONNECTED":
        mark_event = {
            "event": "mark",
            "streamSid": stream_sid,
            "mark": {"name": "responsePart"}
        }
        await connection.send_json(mark_event)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=PORT)