# Meet Voice Cockpit

**Speak your mind. Keep your hands free.**

Voice Cockpit is a small personal project exploring a simple idea: your computer
should be useful even when you are away from the keyboard. An Android phone
handles the microphone and playback; a home server handles speech, replies,
and background work.

![A tour of Voice Cockpit](screenshots/overview.png)

Start a voice session, ask a question or give a supported command, and hear the
reply. If a task takes longer, its result can arrive as an inbox briefing.
Listen when it suits you, rewind a detail, or skip to the next item.

The everyday interface is deliberately small: Voice, Inbox, and Settings.
Developer Mode reveals the technical controls and diagnostics underneath.

## Before trying it

This is source code for a self-hosted Android prototype, rather than a hosted
service or a one-tap download. Check microphone routing and playback on your
Android phone and headset.

Speech recognition and synthesis run on the server CPU. Model-backed replies
and background jobs may use configured external providers or local CLI tools;
this is not a promise of fully offline or entirely local AI.

The current server has no application authentication layer. Use a trusted local
network or private VPN, restrict access with your firewall, and do not expose
port 8820 directly to the internet. Background coding workers can access their
configured workspace; enable them only on a server and directories you control.

[Setup guide](GETTING_STARTED.md) · [Snapshot gallery](screenshots/README.md)
