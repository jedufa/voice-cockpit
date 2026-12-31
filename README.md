# Voice Cockpit

**Speak your mind. Keep your hands free.**

A personal voice terminal for Android and your home server. Start a session,
speak naturally, and hear replies through your headset. Longer jobs can finish
in the background and leave a spoken briefing in your inbox, ready when you are.

![Voice Cockpit: listening, inbox briefings, and voice settings](docs/screenshots/overview.png)

*Actual Flutter UI snapshots with fictional demo data. This is a working prototype,
not an app-store release; it needs a configured server and Android device.*

- **A calm starting point.** One large Start button, with Voice, Inbox, and Settings.
- **A conversation that keeps going.** Auto-listen after replies and adjustable silence detection.
- **Results you can listen to later.** Inbox playback, rewind, skip, and archive controls.
- **More detail when you want it.** Developer Mode exposes diagnostics and latency records.

[Take a closer look](docs/SHARING.md) · [Set up your own instance](docs/GETTING_STARTED.md) · [Full-size snapshots](docs/screenshots/README.md)

---

## Technical overview

Standalone prototype of an **eyes-free, hands-free personal voice terminal** pairing a thin Android Foreground Service client with a Single Brain home server on port **`8820`**.

## Architecture
- **CPU speech recognition and synthesis**:
  - **Streaming CPU STT**: `sherpa-onnx` Zipformer English int8 transducer (`runtime/models/stt/`) with hotword boosting from `vocab.txt`
  - **Streaming CPU TTS**: `piper-tts` (`en_US-lessac-medium.onnx`) sentence-by-sentence streaming + pre-rendered `.wav` inbox briefings (HTTP Range seekable)
  - **Front-Desk Router**: Deterministic **Lane 0** fast path plus Codex `gpt-6-luna` at high reasoning effort for direct replies and routing. Known commands still work if the model is unavailable. Unanswered questions go to a read-only deeper model, with the answer delivered to the inbox.
  - **Lane B Whitelisted Scripts**: `server_status`, `list_repos`, `git_status_all`, `read_file_excerpt`, `inbox_summary`, `time_check`, plus `deploy_staging` (`undo_5s`) and `external_action_demo` (`hard_yn`) Safety Gate demos
  - **Lane C Heavy Workers**: Isolated `agy` / `codex` process groups with `--conversation <uuid>` resume
  - **Deterministic Watchdog**: Pure Python stall/error/rate-limit monitor + spoken briefing generator + anti-spam inbox batching
  - **Two-Layer Correction Log**: `vocab.txt` (STT hotwords) + `rules.md` (plain-English router rules) + `corrections_history.jsonl`
  - **Voice Flight Recorder**: Rolling 24h per-stage latency telemetry (`stt_ms`, `router_ms`, `tts_first_ms`, `total_ms`)
- **Android Thin Client** (`org.voicecockpit.app`):
  - Native Kotlin `VoiceCockpitService` (`foregroundServiceType="microphone|mediaPlayback"`) with `MediaSessionCompat`, `AudioFocusHelper`, 4 synthesized Hann-windowed cockpit cues, 1-second VPN ACK watchdog, `OfflineOutbox` auto-drain, 30-min rolling auto-shutdown, 90–120s long-pause prompt, 4-second reply window, and Phase 0 hardware spike suite.
  - Say **stop** or **pause** during inbox playback or a spoken reply. The app opens a microphone stream to the home server during playback for these controls and closes it when playback ends. **Stop Speaking** is also available on screen.
  - The listening screen shows the microphone Android is using. Voice Cockpit requests a headset microphone for commands and playback controls. Classic Bluetooth uses its call audio profile while that microphone is active.
  - While recording, say **delete it** and pause. Voice Cockpit drops the draft and opens a fresh recording. The **Cancel** button also discards an unsent recording and works offline.
  - Simplified Mode: **Voice**, **Inbox**, **Settings**. Developer Mode adds **Cockpit** and **Diagnostics**.

## Quick Start

The server listens on localhost by default. To connect a phone, bind it to a
trusted LAN or VPN interface and follow the [setup guide](docs/GETTING_STARTED.md).
The server has no application authentication. Keep its port off the public internet.

```bash
# 1. Setup Python 3.12 env and download CPU STT/TTS models
./bin/setup_env.sh

# 2. Run Python tests
.venv/bin/pytest -v

# 3. Install & start systemd --user service on port 8820
./bin/install_service.sh

# 4. Build the Android APK for your server
VOICE_COCKPIT_SERVER_URL=http://YOUR_SERVER:8820 ./bin/build_apk.sh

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
| `VOICE_COCKPIT_HOST` | `127.0.0.1` | Server bind address |
| `VOICE_COCKPIT_SERVER_URL` | `http://localhost:8820` | Initial server URL in the Android build |
| `VOICE_OWNER_EMAIL` | Unset | Default recipient for “email myself” |
| `VOICE_MAIL_STATUS_URL` | Unset | Optional Project Manager mail status endpoint |
| `VOICE_SEND_MAIL_BIN` | Unset | Optional executable mail helper |
| `VOICE_PROJECTS_JSON` | Unset | Optional local project label registry |
| `VOICE_EXTRA_DISK_PATH` | Unset | Optional additional filesystem to show in disk status |

## Codex Worker Wrapper (`bin/codex_worker.py`)
`bin/codex_worker.py` wraps the local Codex CLI (`codex exec` / `codex exec resume`) with structured `stream-json` progress events, thread resume (`--conversation <uuid>` / `--resume-last`), isolated stderr draining, and process-group timeout/cancel teardown:

```bash
# Check local Codex CLI & auth availability
./bin/codex_worker.py --check

# Run a one-off Codex worker task directly
./bin/codex_worker.py --cwd /path/to/repo --output-format text --prompt "Summarize open TODOs"
```
