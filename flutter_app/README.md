# Voice Cockpit Android client

A Flutter interface backed by a native Kotlin foreground service for microphone
capture, headset controls, WebSocket streaming and audio playback.

The default interface has Voice, Inbox and Settings. Enable Developer Mode in
Settings for the full Cockpit and Diagnostics tabs.

See the [project overview](../README.md) and [setup guide](../docs/GETTING_STARTED.md)
for the companion server, Android build and installation steps.

```bash
flutter pub get
flutter analyze
flutter test
```

[UI snapshots and regeneration](../docs/screenshots/README.md) use fake data;
physical Android audio and Bluetooth behavior require device testing.
