import asyncio
import base64
import json
import os
from typing import Optional
import soundfile as sf
import base64
import json
import struct

from websocket import create_connection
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

audio_file = 'sample.wav'

def float_to_16bit_pcm(float32_array):
    clipped = [max(-1.0, min(1.0, x)) for x in float32_array]
    pcm16 = b''.join(struct.pack('<h', int(x * 32767)) for x in clipped)
    return pcm16

def base64_encode_audio(float32_array):
    pcm_bytes = float_to_16bit_pcm(float32_array)
    encoded = base64.b64encode(pcm_bytes).decode('ascii')
    return encoded


def getAudioBase64() -> str:
    data, samplerate = sf.read(audio_file, dtype='float32')
    channel_data = data[:, 0] if data.ndim > 1 else data
    fullAudio = base64_encode_audio(channel_data)
    return fullAudio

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


async def connect() -> None:
    openai_ws: Optional[websockets.WebSocketClientProtocol] = None
    transcript_parts: list[str] = []

    try:       
        if openai_ws is None:
            print("connecting to openai_ws")
            openai_ws = await connect_openai_realtime()
            print("openai_ws:", openai_ws)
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
            audio_b64 = getAudioBase64()

            
            # Write base64 audio payload to a file for debugging/inspection
            try:
                output_path = os.path.join(os.getcwd(), "audio_b64_basic.txt")
                with open(output_path, "w", encoding="utf-8") as f:
                    f.write(audio_b64)
                print(f"[Debug] Wrote audio_b64 to {output_path}")
            except Exception as e:
                print(f"[Debug] Failed to write audio_b64: {e}")            
            
            print("[Debug] Sending input_audio content")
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
                                    "audio": audio_b64,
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
    await connect()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass


