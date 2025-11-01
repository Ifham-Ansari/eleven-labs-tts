import asyncio
import websockets
import json
import pyaudio
import base64
import sys

# API configuration
api_key = ""
agent_id = ""

# Audio configuration
CHUNK = 4096  # Larger chunks for better performance
FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 16000

class VoiceChat:
    def __init__(self):
        self.audio = pyaudio.PyAudio()
        self.input_stream = None
        self.output_stream = None
        self.ws = None
        self.running = False
        self.ready = False
        
    async def connect(self):
        """Connect to ElevenLabs WebSocket"""
        url = f"wss://api.elevenlabs.io/v1/convai/conversation?agent_id={agent_id}"
        headers = {"xi-api-key": api_key}
        
        print("🔌 Connecting to ElevenLabs...")
        self.ws = await websockets.connect(url, extra_headers=headers)
        print("✅ Connected!")
        
        # Send initial conversation configuration
        init_message = {
            "type": "conversation_initiation_client_data",
            "conversation_config_override": {}
        }
        await self.ws.send(json.dumps(init_message))
        print("⏳ Waiting for agent greeting...\n")
        
    async def send_audio(self):
        """Capture and send audio from microphone"""
        # Wait for conversation to be ready (with timeout)
        timeout = 0
        while not self.ready and timeout < 10:  # 5 second timeout
            await asyncio.sleep(0.1)
            timeout += 1
        
        if not self.ready:
            print("⚠️  Starting anyway after timeout...")
        
        print("🎙️  Microphone is now ACTIVE - Start speaking!")

        
        # Open microphone stream
        self.input_stream = self.audio.open(
            format=FORMAT,
            channels=CHANNELS,
            rate=RATE,
            input=True,
            frames_per_buffer=CHUNK
        )
        
        try:
            while self.running:
                # Read audio from microphone
                audio_data = self.input_stream.read(CHUNK, exception_on_overflow=False)
                audio_base64 = base64.b64encode(audio_data).decode('utf-8')
                
                # Send to API
                message = {"user_audio_chunk": audio_base64}
                await self.ws.send(json.dumps(message))
                
                # Small delay to prevent overwhelming the connection
                await asyncio.sleep(0.01)
                
        except Exception as e:
            if self.running:
                print(f"\n❌ Microphone error: {e}")
    
    async def receive_messages(self):
        """Receive and handle messages from agent"""
        try:
            async for message in self.ws:
                data = json.loads(message)
                
                # Handle audio from agent
                if "audio_event" in data:
                    audio_event = data["audio_event"]
                    
                    # Play audio response
                    if "audio_base_64" in audio_event:
                        audio_data = base64.b64decode(audio_event["audio_base_64"])
                        
                        # Initialize speaker if not done
                        if not self.output_stream:
                            self.output_stream = self.audio.open(
                                format=FORMAT,
                                channels=CHANNELS,
                                rate=RATE,
                                output=True,
                                frames_per_buffer=CHUNK
                            )
                        
                        self.output_stream.write(audio_data)
                
                # Show transcription of what you said
                elif "user_transcription" in data:
                    transcript = data["user_transcription"].get("text", "")
                    if transcript:
                        print(f"🎤 You said: {transcript}")
                
                # Show what agent is responding
                elif "agent_response" in data:
                    response = data["agent_response"].get("text", "")
                    if response:
                        print(f"🤖 Agent: {response}\n")
                
                # Detect interruptions
                elif "interruption" in data:
                    print("⚡ [Interrupted]")
                
                # Conversation is ready - start microphone
                elif "conversation_initiation_metadata" in data:
                    self.ready = True
                
                # Handle ping to keep connection alive
                elif "ping" in data:
                    event_id = data["ping"]["event_id"]
                    await self.ws.send(json.dumps({"pong": event_id}))
                
        except websockets.exceptions.ConnectionClosed:
            print("\n🔌 Connection closed by server")
        except Exception as e:
            print(f"\n❌ Connection error: {e}")
        finally:
            self.running = False
    
    async def run(self):
        """Main conversation loop"""
        try:
            await self.connect()
            self.running = True
            
            # Create tasks for sending and receiving
            send_task = asyncio.create_task(self.send_audio())
            receive_task = asyncio.create_task(self.receive_messages())
            
            # Run both tasks concurrently
            await asyncio.gather(send_task, receive_task)
            
        except KeyboardInterrupt:
            print("\n\n👋 Ending conversation...")
        except Exception as e:
            print(f"\n❌ Unexpected error: {e}")
        finally:
            await self.cleanup()
    
    async def cleanup(self):
        """Clean up all resources"""
        print("\n🧹 Cleaning up...")
        self.running = False
        
        # Close microphone
        if self.input_stream:
            try:
                self.input_stream.stop_stream()
                self.input_stream.close()
            except:
                pass
        
        # Close speaker
        if self.output_stream:
            try:
                self.output_stream.stop_stream()
                self.output_stream.close()
            except:
                pass
        
        # Terminate audio
        if self.audio:
            try:
                self.audio.terminate()
            except:
                pass
        
        # Close websocket
        if self.ws:
            try:
                await self.ws.close()
            except:
                pass
        
        print("✅ Cleanup complete. Goodbye!")

if __name__ == "__main__":
    print("ElevenLabs Voice Chat - The Botss Assistant")
  
    
    chat = VoiceChat()
    
    try:
        asyncio.run(chat.run())
    except KeyboardInterrupt:
        print("\n\n👋 Interrupted by user")
        sys.exit(0)