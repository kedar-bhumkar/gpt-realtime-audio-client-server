import asyncio
import base64
import json
import os
from typing import Optional
import audioop
import io
import wave

from dotenv import load_dotenv
import websockets
from websockets.server import serve
from websockets.client import connect as ws_client_connect


load_dotenv()
HOST = os.getenv("AUDIO_WS_HOST", "127.0.0.1")
PORT = int(os.getenv("AUDIO_WS_PORT", "8765"))

OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
OPENAI_REALTIME_MODEL = os.getenv(
    "OPENAI_REALTIME_MODEL", "gpt-4o-realtime-preview-2024-12-17"
)
OPENAI_REALTIME_URL = (
    f"wss://api.openai.com/v1/realtime?model={OPENAI_REALTIME_MODEL}"
)

async def connect_openai_realtime() -> websockets.WebSocketClientProtocol:
    if not OPENAI_API_KEY:
        raise RuntimeError(
            "OPENAI_API_KEY is not set. Set it in your environment or .env file."
        )

    headers = [
        ("Authorization", f"Bearer {OPENAI_API_KEY}"),
        ("OpenAI-Beta", "realtime=v1"),
    ]
    return await ws_client_connect(
        OPENAI_REALTIME_URL,
        extra_headers=headers      
    )


async def handle_client(client_ws: websockets.WebSocketServerProtocol) -> None:
    print("[Server] Client connected")
    openai_ws: Optional[websockets.WebSocketClientProtocol] = None
    audio_buffer = bytearray()
    transcript_parts: list[str] = []
    client_sample_rate: Optional[int] = None
    decoded = None
    try:
        async for message in client_ws:
            print("message type:", type(message))
            # if isinstance(message, (bytes, bytearray)):
            #     print("[Server] Audio chunk received")
            #     # Accumulate raw PCM16 bytes until we receive an 'end' control message
            #     audio_buffer.extend(message)
            #     continue

            # JSON control message
            try:
                data = json.loads(message)
            except Exception:
                continue

            msg_type = data.get("type")

            if msg_type == "start":
                # No-op for simplified flow
                print("[Server] Start received")
                try:
                    sr = data.get("sample_rate")
                    if isinstance(sr, int):
                        client_sample_rate = sr
                except Exception:
                    pass
                continue

            if msg_type == "input_audio_buffer.append":
                # Base64-encoded PCM16 chunk following OpenAI Realtime event name
                print("[Server] input_audio_buffer.append received")
                try:
                    b64 = data.get("audio") or ""
                    if b64:
                        decoded = b64
                        #audio_buffer.extend(decoded)
                        
                        print(f"[Server] Appended {len(decoded)} bytes from input_audio_buffer.append")
                except Exception as e:
                    print(f"[Server] Error: {e}")
                    pass
                continue

            if msg_type == "end":
                print("[Server] End received")
                # if not audio_buffer:
                #     break
                if openai_ws is None:
                    openai_ws = await connect_openai_realtime()
                    # Set session-wide instructions early
                    await openai_ws.send(
                        json.dumps(
                            {
                                "type": "session.update",
                                "session": {
                                  
                                    "instructions": (
                                        "You are a transcription assistant. Convert the user’s incoming audio into an accurate English transcript.\n\n"
                                        "- If the speech is already in English: transcribe verbatim with natural casing and punctuation.\n"
                                        "- If the speech is not in English: translate it to clear, fluent English while preserving meaning and names.\n"
                                        "- Output plain text only: no metadata, no timestamps, no speaker labels, no code blocks, no extra commentary.\n"
                                        "- Do not summarize or omit content; if something is unintelligible, indicate [inaudible]."
                                    )
                                },
                            }
                        )
                    )
                    print("session.update sent")
                    # Send audio as conversation item
                    
                    print("[Debug] Preparing input_audio content")

                    await openai_ws.send(
                        json.dumps(
                            {
                                "type": "conversation.item.create",
                                "item": {
                                    "type": "message",
                                    "role": "user",
                                    "content": [
                                        {
                                            "type": "input_audio",
                                            "audio": decoded
                                       
                                        }
                                    ],
                                },
                            }
                        )
                    )
                    # Request a text response
                    await openai_ws.send(
                        json.dumps(
                            {
                                "type": "response.create",
                                "response": {
                                
                                    "modalities": ["text"],
                                    "instructions": (
                                        "You are a transcription assistant. Convert the user’s incoming audio into an accurate English transcript.\n\n"
                                        "- If the speech is already in English: transcribe verbatim with natural casing and punctuation.\n"
                                        "- If the speech is not in English: translate it to clear, fluent English while preserving meaning and names.\n"
                                        "- Output plain text only: no metadata, no timestamps, no speaker labels, no code blocks, no extra commentary.\n"
                                        "- Do not summarize or omit content; if something is unintelligible, indicate [inaudible]."
                                    ),
                                },
                            }
                        )
                    )
                    print("response.create sent")


                    # Read streaming response until done
                    async for event_text in openai_ws:
                        print("[Debug] event_text:", event_text)
                        if isinstance(event_text, (bytes, bytearray)):
                            continue
                        try:
                            event = json.loads(event_text)
                        except Exception:
                            continue

                        etype = event.get("type")
                        # print(f"[Debug] Event type: {etype}")
                        if etype == "response.output_text.delta":
                            delta = event.get("delta") or ""
                            if delta:
                                transcript_parts.append(delta)
                                print(delta, end="", flush=True)
                        elif etype == "response.output_text.done":
                            print()
                            full = "".join(transcript_parts)
                            print(f"\n[Transcript] {full}")
                            break

    except Exception as e:
        print(f"[Server] Error: {e}")
    finally:
        try:
            if openai_ws is not None:
                await openai_ws.close()
        except Exception:
            pass
        print("[Server] Client disconnected")



async def main() -> None:
    print(f"[Server] Starting at ws://{HOST}:{PORT}")
    async with serve(handle_client, HOST, PORT, max_size=None):
        await asyncio.Future()  # run forever


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass


