import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:voice_cockpit/cockpit_screen.dart';
import 'package:voice_cockpit/models.dart';

import 'app_test.dart' show FakeApiClient, FakeCockpitBridge;

class TopicApiClient extends FakeApiClient {
  @override
  Future<List<InboxItem>> fetchInbox({bool includeArchived = false}) async => [
    for (final (index, title) in ['Train times', 'Mountain weather'].indexed)
      InboxItem.fromJson({
        'id': index + 1,
        'task_name': title,
        'headline': '$title ready. Read it?',
        'briefing_text': '$title: Answer for this topic.',
        'full_text': 'Full response for $title.',
        'audio_url': '/inbox/${index + 1}/audio',
      }),
  ];
}

void main() {
  for (final developerMode in [false, true]) {
    testWidgets(
      'topic titles identify inbox replies in developer mode $developerMode',
      (tester) async {
        SharedPreferences.setMockInitialValues({
          'developer_mode': developerMode,
        });
        await tester.pumpWidget(
          MaterialApp(
            home: CockpitHomeScreen(
              bridge: FakeCockpitBridge(),
              apiClient: TopicApiClient(),
            ),
          ),
        );
        await tester.pump(const Duration(milliseconds: 200));
        await tester.tap(find.text('Inbox').last);
        await tester.pumpAndSettle();
        expect(find.text('Train times ready. Read it?'), findsOneWidget);
        expect(find.text('Mountain weather ready. Read it?'), findsOneWidget);
        await tester.tap(find.text('Train times ready. Read it?'));
        await tester.pumpAndSettle();
        expect(
          find.text('Train times: Answer for this topic.'),
          findsOneWidget,
        );
        expect(
          find.text('Mountain weather: Answer for this topic.'),
          findsNothing,
        );
        await tester.pumpWidget(const SizedBox.shrink());
      },
    );
  }
}
