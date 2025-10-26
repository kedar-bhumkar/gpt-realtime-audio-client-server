import asyncio
import base64
import json
import os
import sys
import struct
from typing import Optional

import soundfile as sf
import websockets


DEFAULT_WS_URL = os.getenv("AUDIO_WS_URL", "ws://localhost:8765")
DEFAULT_AUDIO_PATH = os.getenv("AUDIO_FILE", "sample.wav")


def float_to_16bit_pcm(float_iterable) -> bytes:
    clipped = (max(-1.0, min(1.0, float(x))) for x in float_iterable)
    return b"".join(struct.pack("<h", int(v * 32767)) for v in clipped)


def base64_encode_audio(float_iterable) -> str:
    pcm_bytes = float_to_16bit_pcm(float_iterable)
    return base64.b64encode(pcm_bytes).decode("ascii")


async def stream_wav_over_websocket(
    server_url: str,
    wav_path: str,
    chunk_duration_seconds: float = 0.1,
) -> None:
    """Send base64-encoded PCM via JSON events over WebSocket.

    Protocol:
    - Send start: {"type":"start","format":"pcm16","sample_rate":16000}
    - Send: {"type":"input_audio_buffer.append","audio":"<base64 pcm16>"}
    - Send end: {"type":"end"}
    - Optionally receive: {"type":"transcript","text":"..."}
    """
    if not os.path.exists(wav_path):
        raise FileNotFoundError(f"Audio file not found: {wav_path}")

    # Load audio as float32
    data, samplerate = sf.read(wav_path, dtype="float32")
    channel_data = data[:, 0] if getattr(data, "ndim", 1) > 1 else data
    base64_chunk = base64_encode_audio(channel_data)

    async with websockets.connect(server_url, max_size=None) as ws:
        # announce stream start
        await ws.send(
            json.dumps(
                {
                    "type": "start",
                    "format": "pcm16",
                    "sample_rate": int(samplerate),
                }
            )
        )

        # Send base64-encoded PCM as a single append event
        await ws.send(
            json.dumps(
                {
                    "type": "input_audio_buffer.append",
                    "audio": base64_chunk,
                }
            )
        )

        # signal end of stream
        await ws.send(json.dumps({"type": "end"}))

        # Try to receive transcript message (optional)
        try:
            async for message in ws:
                try:
                    data = json.loads(message)
                except Exception:
                    continue
                if data.get("type") == "transcript":
                    print("Transcript from server:")
                    print(data.get("text", ""))
                    break
        except Exception:
            pass


def main(argv: Optional[list[str]] = None) -> None:
    argv = argv if argv is not None else sys.argv[1:]
    audio_path = argv[0] if argv else DEFAULT_AUDIO_PATH
    server_url = argv[1] if len(argv) > 1 else DEFAULT_WS_URL
    asyncio.run(stream_wav_over_websocket(server_url, audio_path))


if __name__ == "__main__":
    main()


