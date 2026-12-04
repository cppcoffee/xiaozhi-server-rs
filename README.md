# xiaozhi-server-rs

English | [简体中文](README.zh-CN.md)

A Rust server for Xiaozhi ESP32 devices. Speech recognition (ASR), the language model (LLM), and speech synthesis (TTS) use Doubao Speech and Volcengine Ark cloud APIs. No models run locally, so a single host is enough.

## 1. Prerequisites

- Rust 1.88 or later
- Opus development libraries if the bundled `audiopus` build fails:
  - Ubuntu/Debian: `sudo apt install libopus-dev cmake build-essential`
  - macOS: `brew install opus cmake`

## 2. Quick start

```bash
cp -n config.example.toml config.local.toml             # 1. Copy the example config
cargo build --release                                   # 2. Build
./target/release/xiaozhi-server-rs -c config.local.toml   # 3. Start the server
```

After step 1, fill in the following settings in `config.local.toml` before starting the server:

| Setting | Value | Where to find it |
|---|---|---|
| `llm.api_key`, `llm.model` | Ark API key and inference endpoint ID (`ep-xxxx`) | [Volcengine Ark console](https://console.volcengine.com/ark) |
| `speech.api_key` | Doubao Speech project API key, shared by ASR and TTS | [Doubao Speech console](https://console.volcengine.com/speech/app) |
| `tts.voice` | Voice ID, for example `zh_female_xiaohe_uranus_bigtts` | Doubao Speech console |

If `[speech].api_key` is not set, the legacy `appid` and `access_token` fields in `[asr]` and `[tts]` can be used instead.

By default, the server listens on port `8000` for OTA and the config page, and on port `26003` for the device audio WebSocket.

## 3. Connect a device and tune settings

- **Device:** Set the firmware's OTA URL to `http://<server-LAN-IP>:8000/xiaozhi/ota/`. The device discovers its WebSocket URL, `ws://<IP>:26003/xiaozhi/v1/`, from the OTA response.
- **Config page:** Open `http://127.0.0.1:8000/config` in a browser on the server host. Saving the form validates and reloads the configuration. Only local access is allowed. Port changes require a restart.

Common settings (other options use their defaults):

```toml
[server]
http_port = 8000           # OTA and config page
ws_port   = 26003          # Device WebSocket

[vad]
rms_threshold = 500        # Raise for noisy rooms; lower if speech is not detected
start_frames  = 2          # Consecutive voiced frames that start speech (60 ms per frame)
end_frames    = 6          # Consecutive silent frames that end speech (about 360 ms)

[log]
level = "info"             # trace / debug / info / warn / error
dir   = "logs"
```

## 4. Music endpoints (HTTP port 8000 by default)

Devices can stream local music without starting a separate voice session. The server scans `[music].dir` and transcodes MP3, WAV and FLAC files with source sample rates from 8 to 192 kHz into a mono Opus stream.

```toml
[music]
dir = "./music" # Relative to the server's working directory; scanned recursively. A missing directory yields an empty list.
```

```bash
curl -s http://127.0.0.1:8000/xiaozhi/music/list
curl -G --data-urlencode 'id=中秋月.mp3' -o song.bin \
  http://127.0.0.1:8000/xiaozhi/music/play
```

Use a `songs[].id` from the list as the playback ID. IDs are relative paths within the library. Audio is always **16 kHz, mono, 60 ms per frame**, as stated in the `X-Audio-Sample-Rate`, `X-Audio-Channels`, and `X-Audio-Frame-Duration-Ms` headers. The response body is a sequence of `[big-endian u16 length][Opus packet]` records. Record boundaries do not necessarily match HTTP chunks, and the stream is not Ogg. The device reads at its I²S playback rate without buffering the entire track; the server does not add a delay between frames. Up to four streams can be transcoded at once; additional playback requests receive `503`. The music endpoints have no separate authentication and should only be used on a trusted LAN.

`/xiaozhi/music/list` without query parameters still returns the whole library. For sequential playback the firmware starts with `?index=0` (zero-based). The `songs` array contains at most one track the device can use, and `next_index` gives the next position, wrapping to `0` at the end of the library. If no tracks are available, `songs` is empty and `next_index` is `null`. Update the server before updating the firmware.

If the firmware supports selecting a song ID, the assistant can use `music_search`: `{"query":"中秋月"}` searches by title (exact matches first), `{"random":true}` picks one track, and `{}` lists up to eight tracks. Searching does not play music. To play a selection, the assistant passes its exact `id` to `self_audio_speaker_play_music`. Omitting the ID still plays one track in order. Playback starts after the current voice reply and only when the user requests it. If the user changes the selection within the same turn, only the last successfully scheduled track plays. The device does not play tracks continuously. Search and HTTP playback use the same `[music].dir` without requiring another public endpoint or config setting.

### Internet radio (optional)

Install FFmpeg on the server and make sure `ffmpeg` is on `PATH`. Then add station names and **direct stream URLs** to the TOML file the server is using:

```toml
[music.stations]
"新闻广播" = "https://example.com/live.m3u8" # Replace this example with a real station stream.
```

After updating the firmware, try “播放新闻广播” (play News Radio), “随机放个电台” (play a random station), or “有哪些电台” (what stations are available?). The assistant finds configured stations with `music_search` and `source="radio"`, then uses the same playback tool with an ID such as `radio://新闻广播`. Radio stations are not included in the local song list or sequential playback. The server does not expose upstream radio URLs or accept arbitrary URLs from the assistant. Radio continues until a wake-word interruption, disconnection, or the upstream stream ends. Music and radio share the four-stream transcoding limit. If no stations are configured, FFmpeg is not required and local music is unaffected.

## 5. Troubleshooting

```bash
cargo test --locked     # Run tests

# Test the OTA endpoint manually.
curl -s -X POST http://127.0.0.1:8000/xiaozhi/ota/ \
  -H "Host: 192.168.1.100:8000" -H "device-id: aa:bb:cc:dd:ee:ff" \
  -H "client-id: test" -H "device-version: 1.0.0" \
  -d '{"board":{"type":"bread-compact-wifi"}}'
```

| Symptom | What to check first |
|---|---|
| LLM `401` | Verify `llm.api_key` and make sure the model is enabled |
| LLM `404` / model not found | Set `llm.model` to the inference endpoint ID (`ep-xxxxxxxx`), not the model name |
| Speech API `401`, `45000010`, or `45000001` | Verify `speech.api_key` and make sure the ASR/TTS resources are enabled |
| The device does not respond to speech | Try lowering `vad.rms_threshold` and verify that the device's OTA URL points to your server |

## 6. Source layout

| Path | Purpose |
|---|---|
| `src/main.rs`, `src/lib.rs` | Entry point and routing (OTA, WebSocket, and config page) |
| `src/session/` | Connection lifecycle, VAD audio input, conversation turns, and streamed TTS |
| `src/asr/`, `src/tts/`, `src/llm.rs` | Doubao ASR/TTS and Volcengine Ark LLM clients |
| `src/mcp/` | Device MCP client, tool discovery, and validation of read-only device data |
| `src/config.rs`, `src/webcfg.rs` | TOML configuration and the local config page |
| `src/audio.rs`, `src/vad.rs`, `src/protocol.rs`, `src/ota.rs` | Opus codec, energy-based VAD, the Xiaozhi protocol, and OTA |
| `src/music.rs` | Local library scanning, MP3/WAV/FLAC decoding, and framed Opus streaming |
