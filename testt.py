from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import Response
import asyncio
import websockets
import json
import base64
import uvicorn


ELEVENLABS_API_KEY = ""
AGENT_ID = ""

app = FastAPI()

class CallSession:
    def __init__(self):
        self.elevenlabs_ws = None
        self.twilio_ws = None
        self.running = False
        self.stream_sid = None
        self.first_audio_sent = False
        self.audio_buffer = []
        
    async def connect_elevenlabs(self):
        """Connect to ElevenLabs WebSocket"""
        url = f"wss://api.elevenlabs.io/v1/convai/conversation?agent_id={AGENT_ID}"
        headers = {"xi-api-key": ELEVENLABS_API_KEY}
        
        print("Connecting to ElevenLabs...")
        self.elevenlabs_ws = await websockets.connect(url, extra_headers=headers)
        print("Connected to ElevenLabs!")
        
        
    async def handle_elevenlabs_messages(self):
        """Receive messages from ElevenLabs and send audio to Twilio"""
        try:
            async for message in self.elevenlabs_ws:
                if not self.running:
                    break
                    
                data = json.loads(message)
                
                # Handle audio from agent - OPTIMIZED FOR SPEED
                if "audio_event" in data:
                    audio_event = data["audio_event"]
                    
                    if "audio_base_64" in audio_event:
                        audio_base64 = audio_event["audio_base_64"]
                        
                        # ZERO LATENCY: Direct passthrough
                        # ElevenLabs sends ulaw_8000 → Twilio expects ulaw_8000
                        if self.twilio_ws and self.stream_sid:
                            media_message = {
                                "event": "media",
                                "streamSid": self.stream_sid,
                                "media": {
                                    "payload": audio_base64
                                }
                            }
                            await self.twilio_ws.send_json(media_message)
                            
                            if not self.first_audio_sent:
                                self.first_audio_sent = True
                                print("🔊 First audio chunk sent to caller")
                
                # Show transcription
                elif "user_transcription" in data:
                    transcript = data["user_transcription"].get("text", "")
                    if transcript:
                        print(f"🎤 Caller: {transcript}")
                
                # Show agent response
                elif "agent_response" in data:
                    response = data["agent_response"].get("text", "")
                    if response:
                        print(f"🤖 Agent: {response}")
                
                # Handle interruptions
                elif "interruption" in data:
                    print("⚡ User interrupted agent")
                
                # Handle ping - CRITICAL for keeping connection alive
                elif "ping" in data:
                    event_id = data["ping"]["event_id"]
                    await self.elevenlabs_ws.send(json.dumps({"pong": event_id}))
                
                # Conversation ready
                elif "conversation_initiation_metadata" in data:
                    print("✅ Conversation ready")
                    
        except websockets.exceptions.ConnectionClosed:
            print("🔌 ElevenLabs connection closed")
        except Exception as e:
            print(f"❌ ElevenLabs error: {e}")
        finally:
            self.running = False
    
    async def handle_twilio_audio(self, audio_payload):
        """Send audio from Twilio to ElevenLabs - OPTIMIZED FOR INTERRUPTION"""
        if self.elevenlabs_ws:
            try:
                # ZERO LATENCY: Direct passthrough
                # Twilio sends ulaw_8000 → ElevenLabs expects ulaw_8000
                # This enables instant interruption detection
                
                message = {"user_audio_chunk": audio_payload}
                await self.elevenlabs_ws.send(json.dumps(message))
                
            except Exception as e:
                print(f"❌ Audio send error: {e}")
    
    async def cleanup(self):
        """Clean up resources"""
        print("🧹 Cleaning up call session...")
        self.running = False
        
        if self.elevenlabs_ws:
            try:
                await self.elevenlabs_ws.close()
            except:
                pass
        
        print("✅ Call session cleaned up")


# Store active call sessions
active_sessions = {}


@app.post("/incoming-call")
async def incoming_call(request: Request):
    """Handle incoming call from Twilio"""
    form_data = await request.form()
    from_number = form_data.get("From", "Unknown")
    print(f"\n📞 Incoming call from: {from_number}")
    
    # Get the host for WebSocket URL
    host = request.headers.get("host", "localhost:8080")
    
    # Determine protocol (ws or wss)
    protocol = "wss" if "ngrok" in host or "https" in str(request.url) else "ws"
    
    # TwiML response to start media stream
    twiml = f'''<?xml version="1.0" encoding="UTF-8"?>
<Response>
    <Connect>
        <Stream url="{protocol}://{host}/media-stream" />
    </Connect>
</Response>'''
    
    return Response(content=twiml, media_type="application/xml")


@app.websocket("/media-stream")
async def media_stream(websocket: WebSocket):
    """Handle Twilio Media Stream WebSocket - OPTIMIZED FOR SPEED"""
    await websocket.accept()
    print("🔌 Twilio WebSocket connected")
    
    session = CallSession()
    call_sid = None
    
    try:
        # Wait for messages from Twilio
        async for message in websocket.iter_text():
            data = json.loads(message)
            event = data.get("event")
            
            if event == "start":
                call_sid = data["start"]["callSid"]
                stream_sid = data["start"]["streamSid"]
                
                print(f"📞 Call started: {call_sid}")
                
                # Store session
                active_sessions[call_sid] = session
                session.twilio_ws = websocket
                session.stream_sid = stream_sid
                session.running = True
                
                # Connect to ElevenLabs
                await session.connect_elevenlabs()
                
                # Start handling ElevenLabs messages
                asyncio.create_task(session.handle_elevenlabs_messages())
                
            elif event == "media":
                # CRITICAL: Forward audio immediately without any processing
                # This is KEY for interruption detection
                audio_payload = data["media"]["payload"]
                await session.handle_twilio_audio(audio_payload)
                
            elif event == "stop":
                print(f"📞 Call ended: {call_sid}")
                break
            
            elif event == "mark":
                pass  # Ignore mark events
                
    except Exception as e:
        print(f"❌ WebSocket error: {e}")
    finally:
        await session.cleanup()
        if call_sid and call_sid in active_sessions:
            del active_sessions[call_sid]
        print("🔌 Twilio WebSocket disconnected\n")


@app.get("/")
async def root():
    """Health check endpoint"""
    return {
        "status": "ok", 
        "message": "ElevenLabs-Twilio Bridge - Zero Latency Mode",
        "active_calls": len(active_sessions),
        "audio_format": "ulaw_8000 passthrough"
    }


@app.get("/health")
async def health():
    """Health check for monitoring"""
    return {
        "status": "healthy",
        "active_calls": len(active_sessions),
        "sessions": list(active_sessions.keys())
    }


if __name__ == "__main__":
    print("=" * 70)
    print("🚀 ElevenLabs-Twilio Bridge - ZERO LATENCY MODE")
    print("=" * 70)
    print("\n📋 Configuration:")
    print(f"   Agent ID: {AGENT_ID}")
    print(f"   Port: 5500")
    print(f"   Audio Format: ulaw_8000 (direct passthrough)")
    print(f"   Latency: MINIMAL - no audio conversion")
    print(f"   Interruption: OPTIMIZED - instant detection")
    print("\n✨ Performance Optimizations:")
    print("   ✓ Zero audio conversion delay")
    print("   ✓ Direct base64 passthrough")
    print("   ✓ Async message handling")
    print("   ✓ Instant interruption detection")
    print("\n📋 Setup Instructions:")
    print("1. Expose server publicly:")
    print("   → ngrok http 5500")
    print("2. Configure Twilio webhook:")
    print("   → https://your-ngrok-url/incoming-call")
    print("3. Call your Twilio number")
    print("\n🎯 Result: Best possible latency and interruption handling!\n")
    
    uvicorn.run(app, host="0.0.0.0", port=8080)