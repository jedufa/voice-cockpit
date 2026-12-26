# Snapshot gallery

These are the actual Flutter widgets, rendered at a 430 × 900 logical-pixel
phone viewport, with the production dark theme, Roboto and Material icons.
All transcripts, inbox items and connection states are fictional fixtures.
No mailbox, live server, microphone, provider or private runtime state is used.
Android status bars and system navigation are outside these widget snapshots.

![Overview](overview.png)

| Voice session | Inbox briefing | Voice settings |
| --- | --- | --- |
| ![Listening with a live transcript](01-voice.png) | ![Expanded briefing with playback controls](02-inbox.png) | ![Voice preferences and server settings](03-settings.png) |

Individual PNGs are 860 × 1800 pixels. The overview is 3200 × 2400 pixels and
can be shared alongside the [project overview](../SHARING.md).

## Regenerate

From the repository root, with Flutter on PATH:

```bash
FLUTTER_SDK="$(dirname "$(dirname "$(readlink -f "$(command -v flutter)")")")"
cd flutter_app
flutter pub get
flutter test test/sharing_snapshots_test.dart --update-goldens \
  --dart-define="SNAPSHOT_FONT=$FLUTTER_SDK/bin/cache/artifacts/material_fonts/Roboto-Regular.ttf"
```

The explicit `--update-goldens` flag enables image writes. Ordinary test runs
leave these assets untouched. The renderer loads the SDK's own fonts, uses fake
API and native bridge implementations, checks key UI states, and disposes the
screen before rendering the overview. No additional image tools are required.
