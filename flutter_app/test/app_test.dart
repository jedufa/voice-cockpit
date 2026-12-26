import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:voice_cockpit/cockpit_bridge.dart';
import 'package:voice_cockpit/main.dart';
import 'package:voice_cockpit/models.dart';

class FakeCockpitBridge implements CockpitBridge {
  final _controller = StreamController<Map<String, Object?>>.broadcast();
  final List<String> calls = [];

  @override
  Stream<Map<String, Object?>> get events => _controller.stream;

  @override
  Future<Map<String, Object?>> getDiagnostics() async => const {};

  @override
  Future<void> playCue(String cue) async => calls.add('cue:$cue');

  @override
  Future<void> playInboxAudio(String itemId, String audioUrl, String headline) async =>
      calls.add('play:$itemId');

  @override
  Future<void> playNextInbox() async => calls.add('next');

  @override
  Future<bool> requestPermissions() async => true;

  @override
  Future<void> runAudioFocusSpike() async => calls.add('spike:focus');

  @override
  Future<Map<String, Object?>> runAudioRouteSpike() async => const {'ok': true};

  @override
  Future<void> runVpnPingProbe() async => calls.add('spike:vpn');

  @override
  Future<void> seekPlayback(int deltaSec) async => calls.add('seek:$deltaSec');

  @override
  Future<void> sendTextCommand(String text) async => calls.add('text:$text');

  @override
  Future<void> setPhrases(ReflexPhrases phrases) async => calls.add('phrases');

  @override
  Future<void> setCaptureOptions({
    required bool autoSendOnSilence,
    required bool allowSpeakerKnocks,
  }) async => calls.add('opts:$autoSendOnSilence:$allowSpeakerKnocks');

  @override
  Future<void> setServerUrl(String serverUrl) async => calls.add('url:$serverUrl');

  @override
  Future<void> startCapture() async => calls.add('capture:start');

  @override
  Future<void> startSession(String serverUrl) async {
    calls.add('session:start');
    _controller.add({
      'type': 'state',
      'sessionActive': true,
      'wsConnected': true,
      'headsetConnected': true,
      'mode': 'armed_listening',
      'outboxCount': 0,
    });
  }

  @override
  Future<void> stopCapture({bool send = true}) async => calls.add('capture:stop:$send');

  @override
  Future<void> stopPlayback() async => calls.add('stop');

  @override
  Future<void> stopSession() async => calls.add('session:stop');

  @override
  Future<void> syncInboxQueue(List<InboxItem> items) async {}
}

void main() {
  setUp(() {
    SharedPreferences.setMockInitialValues({});
  });

  testWidgets('Voice Cockpit renders tabs and triggers session + cues', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(VoiceCockpitApp(bridge: bridge));
    await tester.pump(const Duration(milliseconds: 200));

    expect(find.text('Voice Cockpit'), findsOneWidget);
    expect(find.text('Arm Voice Session'), findsOneWidget);

    await tester.tap(find.text('Arm Voice Session'));
    await tester.pump();
    expect(bridge.calls, contains('session:start'));

    await tester.ensureVisible(find.text('Rising Chime'));
    await tester.pump();
    await tester.tap(find.text('Rising Chime'));
    await tester.pump();
    expect(bridge.calls, contains('cue:rising_chime'));

    await tester.tap(find.text('Inbox'));
    await tester.pump();
    expect(find.text('Inbox is clear — no pending briefings.'), findsOneWidget);

    await tester.tap(find.text('Diagnostics'));
    await tester.pump();
    expect(find.text('Phase 0 Hardware Spike Suite'), findsOneWidget);
    expect(find.text('Voice Flight Recorder (Last 24h)'), findsOneWidget);

    await tester.tap(find.text('Settings'));
    await tester.pump();
    expect(find.text('5 Local Reflex Phrases (Hard Cap)'), findsOneWidget);
  });

  test('InboxItem parses JSON cleanly', () {
    final item = InboxItem.fromJson({
      'id': 7,
      'task_name': 'Deploy',
      'headline': 'Deploy ready',
      'briefing_text': 'All good.',
      'full_text': 'Full output.',
      'status': 'pending',
      'priority': 'high',
      'audio_url': '/inbox/7/audio',
      'created_at': '2026-12-26T00:00:00Z',
    });
    expect(item.id, 7);
    expect(item.priority, 'high');
    expect(item.toServiceMap()['audio_url'], '/inbox/7/audio');
  });

  testWidgets('inbox_sync bridge event refreshes cleanly and Inbox tab works', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(VoiceCockpitApp(bridge: bridge));
    await tester.pump(const Duration(milliseconds: 200));

    bridge._controller.add({'type': 'inbox_sync', 'pendingCount': 1});
    bridge._controller.add({'type': 'hello', 'pendingInbox': 1});
    bridge._controller.add({'type': 'state', 'reason': 'ws_connected', 'wsConnected': true, 'sessionActive': true});
    await tester.pump(const Duration(milliseconds: 100));

    await tester.tap(find.text('Inbox'));
    await tester.pump(const Duration(milliseconds: 100));
    expect(find.text('Inbox is clear — no pending briefings.'), findsOneWidget);
  });

  testWidgets('capture options switches persist and notify bridge', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(VoiceCockpitApp(bridge: bridge));
    await tester.pump(const Duration(milliseconds: 200));

    expect(find.text('Auto-send on silence (2.2s)'), findsOneWidget);
    expect(find.text('Announce on speaker'), findsOneWidget);

    await tester.tap(find.text('Auto-send on silence (2.2s)'));
    await tester.pump();
    expect(bridge.calls, contains('opts:false:true'));

    await tester.tap(find.text('Announce on speaker'));
    await tester.pump();
    expect(bridge.calls, contains('opts:false:false'));
  });

  testWidgets('global AppBar Stop button appears while playing and stops playback', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(VoiceCockpitApp(bridge: bridge));
    await tester.pump(const Duration(milliseconds: 200));

    expect(find.text('Stop'), findsNothing);

    bridge._controller.add({
      'type': 'state',
      'sessionActive': true,
      'wsConnected': true,
      'mode': 'playing',
    });
    await tester.pump(const Duration(milliseconds: 50));
    await tester.pump();

    expect(find.text('Stop'), findsOneWidget);
    await tester.tap(find.text('Stop'));
    await tester.pump();
    expect(bridge.calls, contains('stop'));
  });
}
