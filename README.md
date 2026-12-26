# voice-cockpit

Standalone prototype of an **eyes-free, hands-free personal voice terminal** pairing a thin Android Foreground Service client (Android phone) with a Single Brain home server on port **`8820`**.

## Architecture
- **Zero-VRAM Server AI Stack** (leaves the GPU undisturbed for `other local models`):
  - **Streaming CPU STT**: `sherpa-onnx` Zipformer English int8 transducer (`runtime/models/stt/`) with hotword boosting from `vocab.txt`
  - **Streaming CPU TTS**: `piper-tts` (`en_US-lessac-medium.onnx`) sentence-by-sentence streaming + pre-rendered `.wav` inbox briefings (HTTP Range seekable)
  - **Front-Desk Router**: Deterministic **Lane 0** fast-path (<5ms) + persistent warm `agy` **Helium instant** (`gemini-helium-low`, `stream-json`, no tools) with direct conversational reply lane and heuristic fallback
  - **Lane B Whitelisted Scripts**: `server_status`, `list_repos`, `git_status_all`, `read_file_excerpt`, `inbox_summary`, `time_check`, plus `deploy_staging` (`undo_5s`) and `external_action_demo` (`hard_yn`) Safety Gate demos
  - **Lane C Heavy Workers**: Isolated `agy` / `codex` process groups with `--conversation <uuid>` resume
  - **Deterministic Watchdog**: Pure Python stall/error/rate-limit monitor + spoken briefing generator + anti-spam inbox batching
  - **Two-Layer Correction Log**: `vocab.txt` (STT hotwords) + `rules.md` (plain-English router rules) + `corrections_history.jsonl`
  - **Voice Flight Recorder**: Rolling 24h per-stage latency telemetry (`stt_ms`, `router_ms`, `tts_first_ms`, `total_ms`)
- **Android Thin Client** (`org.voicecockpit.app`):
  - Native Kotlin `VoiceCockpitService` (`foregroundServiceType="microphone|mediaPlayback"`) with `MediaSessionCompat`, `AudioFocusHelper`, 4 synthesized Hann-windowed cockpit cues, 1-second VPN ACK watchdog, `OfflineOutbox` auto-drain, 30-min rolling auto-shutdown, 90–120s long-pause prompt, 4-second reply window, and Phase 0 hardware spike suite.
  - 4-tab Flutter shell: **Cockpit**, **Inbox**, **Diagnostics**, **Settings**.

## Quick Start

```bash
# 1. Setup Python 3.12 env and download CPU STT/TTS models
./bin/setup_env.sh

# 2. Run Python tests
.venv/bin/pytest -v

# 3. Install & start systemd --user service on port 8820
./bin/install_service.sh

# 4. Build & publish release APK to /update
./bin/build_apk.sh

# 5. Replay test against live WebSocket server
.venv/bin/python bin/replay_cli.py --url ws://127.0.0.1:8820/ws/voice --text "What is the server status?"
```

Open **`http://<your-vpn-ip>:8820/update`** on your phone to install or update the APK.

## Key Environment Variables
| Variable | Default | Description |
|---|---|---|
| `VOICE_COCKPIT_PORT` | `8820` | HTTP + WebSocket port |
| `VOICE_COCKPIT_STATE_DIR` | `~/.local/state/voice-cockpit` | SQLite DB, audio cache, `vocab.txt`, `rules.md` |
| `VOICE_ROUTER_PROVIDER` | `agy_helium` | `agy_helium`, `api`, `heuristic`, or `ollama` |
| `VOICE_ROUTER_MODEL` | `gemini-helium-low` | Front-Desk AI model |
| `VOICE_ROUTER_TIMEOUT_S` | `6.0` | Timeout before heuristic fallback |
