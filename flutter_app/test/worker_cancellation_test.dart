import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:voice_cockpit/cockpit_screen.dart';
import 'package:voice_cockpit/models.dart';

import 'app_test.dart' show FakeApiClient, FakeCockpitBridge;

class CancellationApi extends FakeApiClient {
  final cancelled = <String>[];
  bool failCancel = false;
  Completer<void>? pendingCancel;

  @override
  Future<void> cancelWorker(String jobId) async {
    cancelled.add(jobId);
    if (pendingCancel != null) await pendingCancel!.future;
    if (failCancel) throw Exception('offline');
  }
}

WorkerJob job(String id) => WorkerJob(
  id: id,
  name: 'Task $id',
  startedAt: DateTime.now(),
  progress: 'Running checks',
);

Future<void> openCockpit(WidgetTester tester, CancellationApi api) async {
  await tester.pumpWidget(
    MaterialApp(
      home: CockpitHomeScreen(bridge: FakeCockpitBridge(), apiClient: api),
    ),
  );
  await tester.pump(const Duration(milliseconds: 200));
}

Future<void> openActions(WidgetTester tester) async {
  await tester.longPress(find.byKey(const Key('background-work-status')));
  // The progress spinner intentionally keeps animating while work is running.
  await tester.pump(const Duration(milliseconds: 350));
}

void main() {
  setUp(() => SharedPreferences.setMockInitialValues({}));

  for (final developerMode in [false, true]) {
    testWidgets('cancel only selected worker in developer mode $developerMode', (
      tester,
    ) async {
      SharedPreferences.setMockInitialValues({'developer_mode': developerMode});
      final api = CancellationApi()..workers = [job('one'), job('two')];
      await openCockpit(tester, api);
      await tester.tap(find.byKey(const Key('background-work-status')));
      await tester.pump();
      expect(find.text('Remote work'), findsNothing);
      expect(api.cancelled, isEmpty);

      await openActions(tester);
      await tester.tap(find.text('Keep working'));
      await tester.pump(const Duration(milliseconds: 350));
      expect(api.cancelled, isEmpty);

      await openActions(tester);
      await tester.tap(find.byKey(const Key('cancel-worker-two')));
      await tester.pump(const Duration(milliseconds: 350));
      expect(api.cancelled, ['two']);
      expect(find.text('Cancellation requested for Task two'), findsOneWidget);
      // Acknowledgment isn't completion: keep showing both until server confirms.
      expect(find.text('PC agent working (2)'), findsOneWidget);
      api.workers = [job('one')];
      await tester.pump(const Duration(seconds: 5));
      await tester.pump();
      expect(find.text('PC agent working (1)'), findsOneWidget);
      expect(find.textContaining('Task two •'), findsNothing);
      await tester.pumpWidget(const SizedBox.shrink());
    });
  }

  testWidgets('failed cancellation keeps task visible and allows retry', (
    tester,
  ) async {
    final api = CancellationApi()
      ..workers = [job('one')]
      ..failCancel = true;
    await openCockpit(tester, api);
    await openActions(tester);
    await tester.tap(find.byKey(const Key('cancel-worker-one')));
    await tester.pump(const Duration(milliseconds: 350));
    expect(
      find.text('Could not cancel Task one. Please try again.'),
      findsOneWidget,
    );
    expect(find.text('PC agent working (1)'), findsOneWidget);
    api.failCancel = false;
    await openActions(tester);
    await tester.tap(find.byKey(const Key('cancel-worker-one')));
    await tester.pump(const Duration(milliseconds: 350));
    expect(api.cancelled, ['one', 'one']);
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('pending cancellation prevents duplicate submissions', (
    tester,
  ) async {
    final api = CancellationApi()
      ..workers = [job('one')]
      ..pendingCancel = Completer<void>();
    await openCockpit(tester, api);
    await openActions(tester);
    await tester.tap(find.byKey(const Key('cancel-worker-one')));
    await tester.pump(const Duration(milliseconds: 350));
    await openActions(tester);
    expect(find.text('Requesting cancellation…'), findsOneWidget);
    expect(
      tester
          .widget<ListTile>(find.byKey(const Key('cancel-worker-one')))
          .enabled,
      isFalse,
    );
    await tester.tap(find.byKey(const Key('cancel-worker-one')));
    expect(api.cancelled, ['one']);
    await tester.tap(find.text('Keep working'));
    await tester.pump(const Duration(milliseconds: 350));
    api.pendingCancel!.complete();
    await tester.pump();
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('worker completing while actions are open is not cancelled', (
    tester,
  ) async {
    final api = CancellationApi()..workers = [job('one')];
    await openCockpit(tester, api);
    await openActions(tester);
    api.workers = [];
    await tester.pump(const Duration(seconds: 5));
    await tester.pump();
    await tester.tap(find.byKey(const Key('cancel-worker-one')));
    await tester.pump(const Duration(milliseconds: 350));
    expect(api.cancelled, isEmpty);
    expect(find.byKey(const Key('background-work-status')), findsNothing);
    await tester.pumpWidget(const SizedBox.shrink());
  });
}
