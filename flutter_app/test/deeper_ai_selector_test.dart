import 'dart:async';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:voice_cockpit/cockpit_screen.dart';
import 'package:voice_cockpit/models.dart';

import 'app_test.dart' show FakeApiClient, FakeCockpitBridge;

class AgentApiClient extends FakeApiClient {
  DeeperAiConfig config = const DeeperAiConfig(
    modelId: 'sol',
    reasoningEffort: 'high',
    modelOptions: [
      DeeperAiModelOption(id: 'sol', label: 'Codex Sol'),
      DeeperAiModelOption(id: 'luna', label: 'Luna'),
      DeeperAiModelOption(id: 'custom', label: 'Custom agent'),
    ],
    reasoningEfforts: ['low', 'medium', 'high', 'xhigh'],
  );
  final saves = <(String, String)>[];
  Completer<void>? pendingSave;
  bool failSave = false;
  bool failLoad = false;

  @override
  Future<DeeperAiConfig> fetchDeeperAiConfig() async {
    if (failLoad) throw Exception('offline');
    return config;
  }

  @override
  Future<DeeperAiConfig> saveDeeperAiConfig({
    required String modelId,
    required String reasoningEffort,
  }) async {
    saves.add((modelId, reasoningEffort));
    if (pendingSave != null) await pendingSave!.future;
    if (failSave) throw Exception('offline');
    config = DeeperAiConfig(
      modelId: modelId,
      reasoningEffort: reasoningEffort,
      modelOptions: config.modelOptions,
      reasoningEfforts: config.reasoningEfforts,
    );
    return config;
  }
}

Finder get combo => find.byKey(const Key('deeper-ai-combo'));
DropdownButton<String> comboWidget(WidgetTester tester) =>
    tester.widget<DropdownButton<String>>(combo);

Future<void> openSettings(WidgetTester tester, AgentApiClient api) async {
  await tester.pumpWidget(
    MaterialApp(
      home: CockpitHomeScreen(bridge: FakeCockpitBridge(), apiClient: api),
    ),
  );
  await tester.pumpAndSettle();
  await tester.tap(find.text('Settings'));
  await tester.pumpAndSettle();
  await tester.scrollUntilVisible(
    combo,
    200,
    scrollable: find.byType(Scrollable).first,
  );
  await tester.pumpAndSettle();
}

DeeperAiConfig catalogue({
  int count = 3,
  bool longName = false,
}) => DeeperAiConfig(
  modelId: 'codex:gpt-6.1-sol:high',
  reasoningEffort: 'high',
  modelOptions: [
    const DeeperAiModelOption(
      id: 'codex:gpt-6.1-sol:high',
      label: 'Codex Sol (High)',
      backend: 'codex',
      effort: 'high',
    ),
    const DeeperAiModelOption(
      id: 'gemini-helium-low',
      label: 'Gemini Helium (Low)',
      backend: 'agy',
    ),
    const DeeperAiModelOption(
      id: 'claude-opus-5-5-medium',
      label: 'Claude Opus (Medium)',
      backend: 'agy',
    ),
    for (var i = 3; i < count; i++)
      DeeperAiModelOption(
        id: 'codex:model-$i:xhigh',
        label: longName
            ? 'Codex model $i with a much longer descriptive display name (XHigh)'
            : 'Codex model $i (XHigh)',
        backend: 'codex',
        effort: 'xhigh',
      ),
  ],
  reasoningEfforts: const ['medium', 'high', 'xhigh'],
);

void main() {
  setUp(() => SharedPreferences.setMockInitialValues({}));

  testWidgets('combo opens options, saves selection and restores it', (
    tester,
  ) async {
    final api = AgentApiClient()..config = catalogue();
    await openSettings(tester, api);
    expect(comboWidget(tester).value, 'codex:gpt-6.1-sol:high|high');
    expect(find.text('Gemini Helium (Low)').hitTestable(), findsNothing);
    await tester.tap(combo);
    await tester.pumpAndSettle();
    await tester.tap(find.text('Gemini Helium (Low)').last);
    await tester.pumpAndSettle();
    expect(api.saves, [('gemini-helium-low', '')]);
    expect(comboWidget(tester).value, 'gemini-helium-low|');
    comboWidget(tester).onChanged!('gemini-helium-low|');
    expect(api.saves, hasLength(1));
    await tester.pumpWidget(const SizedBox.shrink());
    await openSettings(tester, api);
    expect(comboWidget(tester).value, 'gemini-helium-low|');
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('pending save disables combo; failed save preserves selection', (
    tester,
  ) async {
    final api = AgentApiClient()
      ..config = catalogue()
      ..pendingSave = Completer<void>()
      ..failSave = true;
    await openSettings(tester, api);
    comboWidget(tester).onChanged!('gemini-helium-low|');
    await tester.pump();
    expect(comboWidget(tester).onChanged, isNull);
    expect(comboWidget(tester).value, 'codex:gpt-6.1-sol:high|high');
    expect(find.byKey(const Key('deeper-ai-saving')), findsOneWidget);
    api.pendingSave!.complete();
    await tester.pumpAndSettle();
    expect(comboWidget(tester).value, 'codex:gpt-6.1-sol:high|high');
    expect(comboWidget(tester).onChanged, isNotNull);
    expect(find.textContaining('Could not save deeper AI'), findsOneWidget);
    api.failSave = false;
    comboWidget(tester).onChanged!('claude-opus-5-5-medium|');
    await tester.pumpAndSettle();
    expect(comboWidget(tester).value, 'claude-opus-5-5-medium|');
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('unavailable configuration disables combo', (tester) async {
    final api = AgentApiClient()..failLoad = true;
    await openSettings(tester, api);
    expect(comboWidget(tester).onChanged, isNull);
    expect(comboWidget(tester).items, isEmpty);
    expect(api.saves, isEmpty);
    await tester.pumpWidget(const SizedBox.shrink());
  });

  testWidgets('all 56 configurations fit a bounded combo on narrow screens', (
    tester,
  ) async {
    await tester.binding.setSurfaceSize(const Size(360, 800));
    addTearDown(() => tester.binding.setSurfaceSize(null));
    final api = AgentApiClient()..config = catalogue(count: 56, longName: true);
    await openSettings(tester, api);
    expect(comboWidget(tester).items, hasLength(56));
    expect(comboWidget(tester).menuMaxHeight, 360);
    await tester.tap(combo);
    await tester.pumpAndSettle();
    final lastOption = find.text(
      'Codex model 55 with a much longer descriptive display name (XHigh)',
    );
    await tester.scrollUntilVisible(
      lastOption,
      250,
      scrollable: find.byType(Scrollable).last,
      maxScrolls: 60,
    );
    await tester.pumpAndSettle();
    await tester.tap(lastOption);
    await tester.pumpAndSettle();
    expect(api.saves, [('codex:model-55:xhigh', 'xhigh')]);
    expect(comboWidget(tester).value, 'codex:model-55:xhigh|xhigh');
    expect(tester.takeException(), isNull);
    await tester.pumpWidget(const SizedBox.shrink());
  });
}
