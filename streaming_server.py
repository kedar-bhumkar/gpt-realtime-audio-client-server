import asyncio
import json
import os
from typing import Optional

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
    client_sample_rate: Optional[int] = None
    transcript_parts: list[str] = []
    awaiting_response: bool = False
    finalizing: bool = False

    openai_reader_task: Optional[asyncio.Task] = None

    async def read_openai_and_forward() -> None:
        nonlocal awaiting_response, finalizing, transcript_parts
        print("[Server] OpenAI reader started")
        try:
            if openai_ws is None:
                print("[Server] OpenAI reader: no socket")
                return
            async for event_text in openai_ws:
                if isinstance(event_text, (bytes, bytearray)):
                    continue
                try:
                    event = json.loads(event_text)
                    print(f"[Server] OpenAI reader: event: {event}")
                except Exception:
                    print("[Server] OpenAI reader: non-JSON event")
                    continue
                etype = event.get("type")
                if not etype:
                    print(f"[Server] OpenAI reader: event with no type: {event}")
                    continue
                print(f"[Server] OpenAI event: {etype}")
                if etype in ("response.output_text.delta","response.text.delta"):
                    # Some models emit response.delta with a nested structure; try common keys
                    delta = event.get("delta") or event.get("output_text") or event.get("text") or ""
                    if isinstance(delta, dict):
                        delta = delta.get("text") or delta.get("output_text") or ""
                    if delta:
                        transcript_parts.append(str(delta))
                        try:
                            print(f"[Server] Sending transcript.delta: {str(delta)}")
                            await client_ws.send(json.dumps({"type": "transcript.delta", "delta": str(delta)}))
                        except Exception:
                            pass
                elif etype == "response.audio.delta":
                    # Ignore audio chunks; we're only forwarding text deltas
                    continue
                elif etype in ("response.output_text.done", "response.completed", "response.done"):
                    awaiting_response = False
                    if finalizing:
                        full = "".join(transcript_parts)
                        try:
                            print(f"[Server] Transcript done: {full}")
                            await client_ws.send(json.dumps({"type": "transcript.done", "text": full}))
                        except Exception:
                            pass
                        break
                elif etype == "error":
                    print(f"[Server] OpenAI error event: {event}")
        except Exception as e:
            print(f"[Server] OpenAI read error: {e}")

    try:
        async for message in client_ws:
            try:
                data = json.loads(message)
            except Exception:
                continue
           
            msg_type = data.get("type")

            if msg_type == "start":
                print("[Server] Start received")
                try:
                    sr = data.get("sample_rate")
                    if isinstance(sr, int):
                        client_sample_rate = sr
                except Exception:
                    pass

                # Connect to OpenAI once at start
                try:
                    openai_ws = await connect_openai_realtime()
                    await openai_ws.send(
                        json.dumps(
                            {
                                "type": "session.update",
                                "session": {
                                    "modalities": ["text"],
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
                    print("[Server] OpenAI connected and session updated")
                    # start background reader to forward streaming deltas immediately
                    openai_reader_task = asyncio.create_task(read_openai_and_forward())
                except Exception as e:
                    print(f"[Server] Failed to connect OpenAI: {e}")
                continue

            if msg_type == "input_audio_buffer.append":
                print(f"[Server] input_audio_buffer.append received: ")
                b64 = data.get("audio") or ""
                if not b64:
                    print(f"[Server] No audio data received")
                    continue
                # Forward chunk upstream if available
                if openai_ws is not None:
                    try:
                        print(f"[Server] Sending audio data to OpenAI")
                        await openai_ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": b64}))
                        # If no response is currently in-flight, request one now to start streaming
                        if not awaiting_response:
                            print("[Server] Committing buffer and creating response")
                            await openai_ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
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
                            awaiting_response = True
                    except Exception as e:
                        print(f"[Server] OpenAI send error: {e}")
                continue

            if msg_type == "end":
                print("[Server] End received")
                finalizing = True
                if openai_ws is not None:
                    try:
                        print("[Server] Final commit and ensure response")
                        await openai_ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
                        if not awaiting_response:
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
                            awaiting_response = True
                    except Exception as e:
                        print(f"[Server] OpenAI finalize error: {e}")
                else:
                    # No OpenAI; send a simple done
                    try:
                        await client_ws.send(json.dumps({"type": "transcript.done", "text": "(no OpenAI configured)"}))
                    except Exception:
                        pass
                continue

    except Exception as e:
        print(f"[Server] Error: {e}")
    finally:
        try:
            if openai_reader_task is not None:
                openai_reader_task.cancel()
        except Exception:
            pass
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


