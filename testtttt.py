from fastapi import FastAPI, WebSocket, Request, WebSocketDisconnect
from fastapi.responses import Response
import asyncio
import websockets
import json
import uvicorn

ELEVENLABS_API_KEY = ""
AGENT_ID = ""

app = FastAPI()


@app.post("/voice")
async def voice(request: Request):
    """Twilio voice webhook - called when someone calls your Twilio number"""
    
    # Get the host URL from the request
    host = request.headers.get("host")
    protocol = "wss" if "https" in str(request.url) else "ws"
    
    # TwiML response that connects the call to our WebSocket
    twiml = f"""<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Connect>
        <Stream url="{protocol}://{host}/media-stream" />
    </Connect>
</Response>"""
    
    print("Incoming call - Connecting to media stream")
    return Response(content=twiml, media_type="application/xml")


@app.websocket("/media-stream")
async def media_stream(websocket: WebSocket):
    """WebSocket endpoint that bridges Twilio and ElevenLabs"""
    await websocket.accept()
    print("✅ Twilio WebSocket connected")
    
    elevenlabs_ws = None
    stream_sid = None
    
    try:
        # Connect to ElevenLabs
        url = f"wss://api.elevenlabs.io/v1/convai/conversation?agent_id={AGENT_ID}"
        elevenlabs_ws = await websockets.connect(
            url,
            extra_headers={"xi-api-key": ELEVENLABS_API_KEY}
        )
        print("✅ Connected to ElevenLabs")
        
        # Send initial conversation config to ElevenLabs
        await elevenlabs_ws.send(json.dumps({
            "type": "conversation_initiation_client_data",
            "conversation_config_override": {
                "agent": {
                    "prompt": {
                        "prompt": "You are a helpful AI assistant speaking on the phone."
                    }
                },
                "tts": {
                    "model_id": "eleven_turbo_v2_5"
                }
            }
        }))
        
        async def forward_twilio_to_elevenlabs():
            """Forward audio from Twilio to ElevenLabs"""
            try:
                async for message in websocket.iter_text():
                    data = json.loads(message)
                    event_type = data.get("event")
                    
                    if event_type == "start":
                        nonlocal stream_sid
                        stream_sid = data.get("streamSid")
                        print(f"📞 Stream started: {stream_sid}")
                        
                    elif event_type == "media":
                        # Forward audio to ElevenLabs
                        audio_payload = data["media"]["payload"]
                        await elevenlabs_ws.send(json.dumps({
                            "type": "audio",
                            "audio_event": {
                                "audio_base_64": audio_payload,
                                "sample_rate": 8000
                            }
                        }))
                        
                    elif event_type == "stop":
                        print("📵 Stream stopped")
                        break
                        
            except WebSocketDisconnect:
                print("Twilio disconnected")
            except Exception as e:
                print(f"Error in Twilio->ElevenLabs: {e}")
        
        async def forward_elevenlabs_to_twilio():
            """Forward audio from ElevenLabs to Twilio"""
            try:
                async for message in elevenlabs_ws:
                    response = json.loads(message)
                    response_type = response.get("type")
                    
                    if response_type == "audio":
                        # Get audio from ElevenLabs
                        audio_data = response.get("audio_event", {}).get("audio_base_64")
                        
                        if audio_data and stream_sid:
                            # Send to Twilio
                            await websocket.send_json({
                                "event": "media",
                                "streamSid": stream_sid,
                                "media": {
                                    "payload": audio_data
                                }
                            })
                            
                    elif response_type == "interruption":
                        # User interrupted the bot - clear Twilio's audio queue
                        print("🔇 User interrupted")
                        if stream_sid:
                            await websocket.send_json({
                                "event": "clear",
                                "streamSid": stream_sid
                            })
                            
                    elif response_type == "ping":
                        # Respond to ping to keep connection alive
                        await elevenlabs_ws.send(json.dumps({
                            "type": "pong",
                            "event_id": response.get("ping_event", {}).get("event_id")
                        }))
                        
            except websockets.exceptions.ConnectionClosed:
                print("ElevenLabs disconnected")
            except Exception as e:
                print(f"Error in ElevenLabs->Twilio: {e}")
        
        # Run both directions concurrently
        await asyncio.gather(
            forward_twilio_to_elevenlabs(),
            forward_elevenlabs_to_twilio()
        )
        
    except Exception as e:
        print(f"❌ Error in media stream: {e}")
    finally:
        if elevenlabs_ws:
            await elevenlabs_ws.close()
        print("🔌 Call ended")


@app.get("/")
async def root():
    """Health check endpoint"""
    return {
        "status": "ok", 
        "message": "Twilio-ElevenLabs bot is running",
        "agent_id": AGENT_ID
    }


if __name__ == "__main__":
    print("🚀 Starting Twilio-ElevenLabs bot server...")
    print("📝 Configure Twilio webhook to: https://your-domain.com/voice")
    print("🔧 Make sure to expose this with ngrok or similar")
    uvicorn.run(app, host="0.0.0.0", port=8080)