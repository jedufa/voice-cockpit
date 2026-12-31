import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:voice_cockpit/api_client.dart';
import 'package:voice_cockpit/cockpit_bridge.dart';
import 'package:voice_cockpit/cockpit_screen.dart';
import 'package:voice_cockpit/main.dart';
import 'package:voice_cockpit/models.dart';

class FakeApiClient extends CockpitApiClient {
  FakeApiClient({this.manifest}) : super(baseUrl: 'http://127.0.0.1:8820');

  final ApkManifestInfo? manifest;
  List<WorkerJob> workers = [];
  bool workersOffline = false;
  List<InboxItem> inboxItems = const [];
  bool failArchive = false;

  @override
  Future<List<WorkerJob>> fetchActiveWorkers() async {
    if (workersOffline) throw Exception('offline');
    return workers;
  }

  @override
  Future<CockpitHealth> checkHealth() async => const CockpitHealth(ok: true, sttEngine: 'stub', ttsEngine: 'stub', routerProvider: 'agy_helium');

  @override
  Future<List<InboxItem>> fetchInbox({bool includeArchived = false}) async => inboxItems;

  @override
  Future<void> archiveInbox(int id) async {
    if (failArchive) throw Exception('offline');
  }

  @override
  Future<List<FlightRecord>> fetchFlightRecorder() async => const [];

  @override
  Future<CorrectionsSnapshot> fetchCorrections() async => const CorrectionsSnapshot(vocabText: '', rulesMarkdown: '', rulesCount: 0, vocabCount: 0);

  @override
  Future<ApkManifestInfo?> fetchApkManifest() async => manifest;
}

class FakeCockpitBridge implements CockpitBridge {
  final _controller = StreamController<Map<String, Object?>>.broadcast();
  final List<String> calls = [];
  bool allowPermissions = true;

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
  Future<bool> requestPermissions() async => allowPermissions;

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
    required int silenceAutoSendSec,
    required bool handsFreeLoop,
    required bool allowSpeakerKnocks,
  }) async => calls.add('opts:$autoSendOnSilence:$silenceAutoSendSec:$handsFreeLoop:$allowSpeakerKnocks');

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
  Future<void> stopSession() async {
    calls.add('session:stop');
    _controller.add({
      'type': 'state',
      'sessionActive': false,
      'wsConnected': false,
      'headsetConnected': true,
      'mode': 'idle',
      'outboxCount': 0,
    });
  }

  @override
  Future<void> syncInboxQueue(List<InboxItem> items) async {}
}

void main() {
  setUp(() {
    SharedPreferences.setMockInitialValues({});
  });

  testWidgets('background tasks survive unrelated inbox events and restore after reconnect', (tester) async {
    final bridge = FakeCockpitBridge();
    final api = FakeApiClient();
    WorkerJob job(String id) => WorkerJob(
      id: id, name: 'Task $id', startedAt: DateTime.now().subtract(const Duration(minutes: 2)), progress: 'Running checks',
    );
    api.workers = [job('1'), job('2')];
    await tester.pumpWidget(MaterialApp(home: CockpitHomeScreen(bridge: bridge, apiClient: api)));
    await tester.pump(const Duration(milliseconds: 200));
    expect(find.text('PC agent working (2)'), findsOneWidget);
    expect(find.textContaining('Running checks'), findsNWidgets(2));
    expect(find.textContaining('2m'), findsNWidgets(2));

    bridge._controller.add({'type': 'inbox_sync'});
    await tester.pump(const Duration(milliseconds: 100));
    expect(find.text('PC agent working (2)'), findsOneWidget);

    api.workers = [job('2')];
    await tester.pump(const Duration(seconds: 5));
    await tester.pump();
    expect(find.text('PC agent working (1)'), findsOneWidget);
    expect(find.textContaining('Task 1 •'), findsNothing);

    api.workersOffline = true;
    await tester.pump(const Duration(seconds: 5));
    await tester.pump();
    expect(find.text('PC work status unavailable — reconnecting…'), findsOneWidget);
    expect(find.textContaining('Task 2 •'), findsOneWidget);

    api.workersOffline = false;
    api.workers = [];
    await tester.pump(const Duration(seconds: 5));
    await tester.pump();
    expect(find.byKey(const Key('background-work-status')), findsNothing);
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('worker start immediately shows indicator without hiding microphone state', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(MaterialApp(home: CockpitHomeScreen(bridge: bridge, apiClient: FakeApiClient())));
    await tester.pump(const Duration(milliseconds: 200));
    bridge._controller.add({'type': 'state', 'sessionActive': true, 'mode': 'capturing'});
    bridge._controller.add({'type': 'worker_started', 'jobId': 'one', 'taskName': 'Build app'});
    await tester.pump(const Duration(milliseconds: 100));
    expect(find.text('PC agent working (1)'), findsOneWidget);
    expect(find.text('Listening… speak freely'), findsOneWidget);
    final icon = tester.widget<Icon>(find.byIcon(Icons.mic_rounded));
    expect(icon.color, const Color(0xFFC084FC));
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('Simplified Mode is default with large circle button and Developer Mode toggle', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(VoiceCockpitApp(bridge: bridge));
    await tester.pump(const Duration(milliseconds: 200));

    // Simplified default view: 3 tabs, no Diagnostics tab.
    expect(find.text('Voice Cockpit'), findsOneWidget);
    expect(find.text('Voice'), findsOneWidget);
    expect(find.text('Inbox'), findsOneWidget);
    expect(find.text('Settings'), findsOneWidget);
    expect(find.text('Diagnostics'), findsNothing);
    expect(find.byKey(const Key('simple-main-circle-button')), findsOneWidget);
    expect(find.text('Start'), findsOneWidget);

    // Tap big circular button to activate and deactivate.
    await tester.tap(find.byKey(const Key('simple-main-circle-button')));
    await tester.pump(const Duration(milliseconds: 50));
    await tester.pump();
    expect(bridge.calls, contains('session:start'));
    expect(find.text('Active'), findsOneWidget);

    await tester.tap(find.byKey(const Key('simple-main-circle-button')));
    await tester.pump(const Duration(milliseconds: 50));
    await tester.pump();
    expect(bridge.calls, contains('session:stop'));
    expect(find.text('Start'), findsOneWidget);

    // Open Settings -> toggle Developer Mode on -> full 4-tab view appears.
    await tester.tap(find.text('Settings'));
    await tester.pump();
    await tester.tap(find.byKey(const Key('developer-mode-switch')));
    await tester.pump();
    expect(find.text('Cockpit'), findsOneWidget);
    expect(find.text('Diagnostics'), findsOneWidget);

    await tester.tap(find.text('Cockpit'));
    await tester.pump();
    expect(find.text('Arm Voice Session'), findsOneWidget);
    await tester.scrollUntilVisible(
      find.text('Rising Chime'),
      200,
      scrollable: find.byType(Scrollable).first,
    );
    await tester.drag(find.byType(ListView).first, const Offset(0, -180));
    await tester.pump();
    await tester.tap(find.text('Rising Chime'));
    await tester.pump();
    expect(bridge.calls, contains('cue:rising_chime'));

    await tester.tap(find.text('Diagnostics'));
    await tester.pump();
    expect(find.text('Phase 0 Hardware Spike Suite'), findsOneWidget);
    expect(find.text('Voice Flight Recorder (Last 24h)'), findsOneWidget);

    // Toggle back to Simplified Mode cleanly.
    await tester.tap(find.text('Settings'));
    await tester.pump();
    await tester.tap(find.byKey(const Key('developer-mode-switch')));
    await tester.pump();
    expect(find.text('Diagnostics'), findsNothing);
    expect(find.text('Voice'), findsOneWidget);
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

    // Voice defaults now live cleanly inside Settings!
    await tester.tap(find.text('Settings'));
    await tester.pump();

    expect(find.text('Voice Defaults'), findsOneWidget);
    expect(find.text('Hands-free auto-listen'), findsOneWidget);
    expect(find.text('Auto-send on silence (10s)'), findsOneWidget);
    expect(find.byKey(const Key('silence-timeout-slider')), findsOneWidget);
    expect(find.text('Announce on speaker'), findsOneWidget);

    await tester.tap(find.text('Auto-send on silence (10s)'));
    await tester.pump();
    expect(bridge.calls, contains('opts:false:10:true:true'));

    await tester.tap(find.text('Announce on speaker'));
    await tester.pump();
    expect(bridge.calls, contains('opts:false:10:true:false'));
  });

  testWidgets('APK update light and plain-English ? User Guide appear cleanly', (tester) async {
    final bridge = FakeCockpitBridge();
    final api = FakeApiClient(
      manifest: const ApkManifestInfo(available: true, buildId: 'newer-build-999'),
    );
    await tester.pumpWidget(
      MaterialApp(
        home: CockpitHomeScreen(bridge: bridge, apiClient: api),
      ),
    );
    await tester.pump(const Duration(milliseconds: 200));

    // Glowing APK update light visible on AppBar!
    expect(find.byKey(const Key('apk-update-light')), findsOneWidget);
    expect(find.byKey(const Key('connection-dot')), findsOneWidget);

    // Open Settings tab and tap ? User Guide button.
    await tester.tap(find.text('Settings'));
    await tester.pump(const Duration(milliseconds: 200));
    expect(find.text('APK Update Available'), findsOneWidget);
    await tester.tap(find.byKey(const Key('appbar-guide-button')));
    await tester.pump(const Duration(milliseconds: 300));
    expect(find.text('Quick User Guide'), findsWidgets);
    expect(find.text('1. Getting Started'), findsOneWidget);
    expect(find.text('2. Key Phrases'), findsOneWidget);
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

  testWidgets('microphone label follows the reported input while a headset is connected', (tester) async {
    final bridge = FakeCockpitBridge();
    await tester.pumpWidget(MaterialApp(home: CockpitHomeScreen(bridge: bridge, apiClient: FakeApiClient())));
    await tester.pump();

    void showInput(String mode, String? input) => bridge._controller.add({
      'type': 'state',
      'sessionActive': true,
      'wsConnected': true,
      'headsetConnected': true,
      'mode': mode,
      'microphoneInput': input,
    });

    showInput('capturing', 'Phone microphone');
    await tester.pump(const Duration(milliseconds: 50));
    await tester.pump();
    expect(find.text('Phone microphone'), findsOneWidget);

    showInput('playing', 'Bluetooth headset microphone');
    await tester.pump(const Duration(milliseconds: 50));
    await tester.pump();
    expect(find.text('Phone microphone'), findsNothing);
    expect(find.text('Bluetooth headset microphone'), findsOneWidget);

    showInput('armed_listening', null);
    await tester.pump(const Duration(milliseconds: 50));
    await tester.pump();
    expect(find.byKey(const Key('active-microphone')), findsNothing);
  });

  testWidgets('Start button waits for microphone permission before starting session', (tester) async {
    final bridge = FakeCockpitBridge()..allowPermissions = false;
    await tester.pumpWidget(MaterialApp(home: CockpitHomeScreen(bridge: bridge, apiClient: FakeApiClient())));
    await tester.pump(const Duration(milliseconds: 200));

    await tester.tap(find.byKey(const Key('simple-main-circle-button')));
    await tester.pumpAndSettle();

    expect(bridge.calls, isNot(contains('session:start')));
    expect(find.text('Microphone permission is required for voice capture.'), findsOneWidget);
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('startup syncs saved URL/phrases and shows priority-first inbox item plus confirm/alert notices', (tester) async {
    SharedPreferences.setMockInitialValues({
      'server_url': 'http://10.0.0.5:8820',
      'developer_mode': true,
    });
    final bridge = FakeCockpitBridge();
    final api = FakeApiClient()
      ..failArchive = true
      ..inboxItems = [
        InboxItem.fromJson({
          'id': 2,
          'task_name': 'Urgent',
          'headline': 'Urgent failure',
          'briefing_text': 'Urgent details',
          'full_text': 'Urgent details',
          'status': 'pending',
          'priority': 'high',
          'audio_url': '/inbox/2/audio',
          'created_at': '2026-12-31T00:00:00Z',
        }),
        InboxItem.fromJson({
          'id': 1,
          'task_name': 'Normal',
          'headline': 'Routine update',
          'briefing_text': 'Normal details',
          'full_text': 'Normal details',
          'status': 'pending',
          'priority': 'normal',
          'audio_url': '/inbox/1/audio',
          'created_at': '2026-12-31T00:00:00Z',
        }),
      ];
    await tester.pumpWidget(MaterialApp(home: CockpitHomeScreen(bridge: bridge, apiClient: api)));
    await tester.pump(const Duration(milliseconds: 200));

    expect(bridge.calls, contains('url:http://10.0.0.5:8820'));
    expect(bridge.calls, contains('phrases'));
    await tester.scrollUntilVisible(
      find.text('Latest inbox: Urgent failure'),
      200,
      scrollable: find.byType(Scrollable).first,
    );
    expect(find.text('Latest inbox: Urgent failure'), findsOneWidget);

    bridge._controller.add({'type': 'confirm_prompt', 'promptText': 'Send email? Yes or no.'});
    await tester.pump();
    await tester.scrollUntilVisible(
      find.text('Send email? Yes or no.'),
      200,
      scrollable: find.byType(Scrollable).first,
    );
    expect(find.text('Send email? Yes or no.'), findsOneWidget);

    bridge._controller.add({'type': 'confirm_result', 'summary': 'Cancelled.'});
    await tester.pump();
    expect(find.text('Cancelled.'), findsOneWidget);

    bridge._controller.add({'type': 'alert', 'taskName': 'Deploy', 'message': 'Silent for 180s'});
    await tester.pump();
    expect(find.text('Deploy: Silent for 180s'), findsOneWidget);

    // Archive failure shows SnackBar rather than throwing unhandled exception.
    await tester.tap(find.text('Inbox'));
    await tester.pumpAndSettle();
    await tester.tap(find.text('Urgent failure'));
    await tester.pumpAndSettle();
    await tester.tap(find.text('Archive'));
    await tester.pumpAndSettle();
    expect(find.textContaining('Could not archive item:'), findsOneWidget);
    await tester.pumpWidget(const SizedBox.shrink());
  });
}
