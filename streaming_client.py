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


async def _receiver(ws: websockets.WebSocketClientProtocol) -> None:
    try:
        async for message in ws:
            try:
                data = json.loads(message)
            except Exception:
                continue
            mtype = data.get("type")
            if mtype == "transcript.delta":
                delta = data.get("delta", "")
                if delta:
                    print(delta, end="", flush=True)
            elif mtype == "transcript.done":
                text = data.get("text", "")
                if text:
                    print()
                    print(text)
                break
    except Exception:
        pass


async def stream_wav_over_websocket(
    server_url: str,
    wav_path: str,
    chunk_duration_seconds: float = 5,
) -> None:
    """Continuously stream audio chunks and print server responses concurrently."""
    if not os.path.exists(wav_path):
        raise FileNotFoundError(f"Audio file not found: {wav_path}")

    # Inspect audio header to get samplerate without loading whole file
    samplerate = sf.info(wav_path).samplerate

    async with websockets.connect(server_url, max_size=None) as ws:
        print(f"[Client] Sending start message")
        await ws.send(
            json.dumps(
                {
                    "type": "start",
                    "format": "pcm16",
                    "sample_rate": int(samplerate),
                }
            )
        )

        recv_task = asyncio.create_task(_receiver(ws))

        frames_per_chunk = max(1, int(samplerate * chunk_duration_seconds))
        print(f"[Client] Frames per chunk: {frames_per_chunk}")

        try:
            print(f"[Client] Reading audio file: {wav_path}")
            with sf.SoundFile(wav_path, mode="r") as f:
                total_frames = getattr(f, "frames", None)
                if not isinstance(total_frames, int):
                    try:
                        total_frames = len(f)
                    except Exception:
                        total_frames = None
                while True:
                    if isinstance(total_frames, int):
                        current = f.tell()
                        #print(f"[Client] Current frame: {current} of {total_frames}")
                        if current >= total_frames:
                            break
                        to_read = min(frames_per_chunk, max(0, total_frames - current))                        
                        #print(f"[Client] To read: {to_read}")
                        if to_read <= 0:
                            break
                    else:
                        to_read = frames_per_chunk
                    block = f.read(to_read, dtype="float32")
                    if block is None or len(block) == 0:
                        break
                    channel_data = block[:, 0] if getattr(block, "ndim", 1) > 1 else block
                    b64 = base64_encode_audio(channel_data)
                    await ws.send(
                        json.dumps(
                            {
                                "type": "input_audio_buffer.append",
                                "audio": b64,
                            }
                        )
                    )
                    # pace like realtime
                    await asyncio.sleep(max(0.0, chunk_duration_seconds))
        finally:
            print("[Client] Sending end message")
            await ws.send(json.dumps({"type": "end"}))

        await recv_task


def main(argv: Optional[list[str]] = None) -> None:
    argv = argv if argv is not None else sys.argv[1:]
    audio_path = argv[0] if argv else DEFAULT_AUDIO_PATH
    server_url = argv[1] if len(argv) > 1 else DEFAULT_WS_URL
    asyncio.run(stream_wav_over_websocket(server_url, audio_path))


if __name__ == "__main__":
    main()


