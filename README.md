## Audio WebSocket Tester (OpenAI Realtime)

This project contains:

- `server.py`: A WebSocket server that accepts streamed PCM audio and forwards it to OpenAI Realtime, printing the transcription to the terminal and sending it back to the client.
- `client.py`: A simple client that reads a WAV file and streams raw PCM frames over the WebSocket.

### Prerequisites

- Python 3.10+
- An OpenAI API key with access to Realtime models

### Setup

1. Create a virtual environment and install dependencies:

```bash
python -m venv .venv
. .venv/Scripts/activate  # Windows PowerShell: . .venv/Scripts/Activate.ps1
pip install -r requirements.txt
```

2. Configure environment variables (create a `.env` file or set in your shell):

```bash
copy .env.example .env  # Windows

# Edit .env and set your key
# OPENAI_API_KEY=sk-...
```

Available variables:

- `OPENAI_API_KEY` (required): Your OpenAI API key
- `OPENAI_REALTIME_MODEL` (optional): Defaults to `gpt-4o-realtime-preview-2024-12-17`
- `AUDIO_WS_HOST` (optional): Defaults to `127.0.0.1`
- `AUDIO_WS_PORT` (optional): Defaults to `8765`

### Audio format

The client reads a WAV file and sends only the raw PCM frames (no header). For best results, provide audio as:

- Mono (1 channel)
- 16-bit signed PCM (2 bytes per sample)
- 16 kHz sample rate

If your file differs, the client will warn but still stream the data.

### Run

1. Start the server:

```bash
python server.py
```

2. Stream an audio file from the client (default `sample.wav`):

```bash
python client.py sample.wav
```

Optionally specify a custom WebSocket URL:

```bash
python client.py sample.wav ws://localhost:8765
```

The server terminal will print incremental transcription and the final transcript. The client will also print the final transcript message if received.

### Notes

- This demo follows the OpenAI Realtime WebSocket guidance. See:
  - Realtime WebSocket: `https://platform.openai.com/docs/guides/realtime-websocket?connection-example=python`
  - Realtime prompting: `https://platform.openai.com/docs/guides/realtime-models-prompting`



