# Try Voice Cockpit

You need a Linux home server with Python 3.12 and `uv`, plus Flutter, JDK 17
and the Android SDK to build the client. A physical Android phone and headset are
needed to verify microphone routing and hands-free playback.

## 1. Get the code and server dependencies

Copy the repository’s HTTPS clone URL from GitHub and use it in place of `REPOSITORY_URL`.

```bash
git clone REPOSITORY_URL
cd voice-cockpit
./bin/setup_env.sh
.venv/bin/pytest -q
```

Setup downloads speech models from GitHub and Hugging Face. These downloads are
substantial. If a model download fails, the server can start with a stub or
fallback engine; check `/health` before expecting real speech recognition.

## 2. Start a bounded first session

The deterministic router handles supported commands without a model provider:

```bash
VOICE_ROUTER_PROVIDER=heuristic VOICE_COCKPIT_HOST=127.0.0.1 ./bin/start_server.sh
```

In another terminal:

```bash
curl http://127.0.0.1:8820/health
.venv/bin/python bin/replay_cli.py --url ws://127.0.0.1:8820/ws/voice --text "What is the server status?"
```

For phone access, stop this foreground process and restart it with
`VOICE_COCKPIT_HOST` set to the server's trusted LAN or VPN interface address.
Allow port 8820 only from your trusted devices. There is no app authentication;
do not forward this port on your router. Configure a supported model provider
separately if you want open-ended replies or agent jobs (see the root README).

## 3. Build and install the Android client

Replace the example hostname with your reachable LAN or VPN server address:

```bash
VOICE_COCKPIT_SERVER_URL=http://YOUR_SERVER:8820 ./bin/build_apk.sh
```

The build script runs Flutter analysis and tests and writes the APK to
`runtime/artifacts/voice-cockpit-release.apk`. With the server running, open
`http://YOUR_SERVER:8820/update` on the phone and follow Android's prompts to
install from that source. This is a development APK, not a Play Store release.

Open Settings, check the server address, save, grant microphone permissions,
and tap Start. First verify a short command and a spoken reply with the phone
nearby. Then check your headset. The `?` button opens the in-app user guide.

## Optional: start at login

On your own Linux server, `./bin/install_service.sh` installs and starts a user
systemd service. Set the intended `VOICE_COCKPIT_HOST` and router variables when
running it; its default bind address is `127.0.0.1`. Review firewall access first.
This replaces any existing `voice-cockpit.service` for that user.

## Optional integrations

Configure `VOICE_PROJECTS_JSON` to use your own project labels. Set
`VOICE_OWNER_EMAIL`, `VOICE_MAIL_STATUS_URL`, and `VOICE_SEND_MAIL_BIN`
only if you use the Project Manager mail integration. Keep those values in
local service configuration.

The Android app ID is `org.voicecockpit.app`. It installs separately from builds
with a different app ID. Set the server URL in Settings after installing.
