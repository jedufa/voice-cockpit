// Actual app widgets and fictional data. See docs/screenshots/README.md.
import 'dart:async';
import 'dart:io';
import 'dart:ui' as ui;
import 'package:flutter/material.dart';
import 'package:flutter/rendering.dart';
import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:voice_cockpit/cockpit_screen.dart';
import 'package:voice_cockpit/models.dart';
import 'package:voice_cockpit/theme.dart';
import 'app_test.dart' show FakeApiClient, FakeCockpitBridge;

class SnapshotApi extends FakeApiClient {
  @override
  Future<List<InboxItem>> fetchInbox({bool includeArchived = false}) async => [
    const InboxItem(
      id: 1,
      taskName: 'Weekend project',
      headline: 'Your project briefing is ready',
      briefingText:
          'The checks are complete. Your next step is to review the changes when you have a moment.',
      fullText: 'Fictional demo briefing.',
      status: 'pending',
      priority: 'normal',
      audioUrl: '/inbox/1/audio',
      createdAt: '2026-12-26T09:00:00Z',
    ),
    const InboxItem(
      id: 2,
      taskName: 'Home server',
      headline: 'All systems looking good',
      briefingText: 'The server is online and ready for your next request.',
      fullText: 'Fictional demo briefing.',
      status: 'pending',
      priority: 'normal',
      audioUrl: '/inbox/2/audio',
      createdAt: '2026-12-26T09:05:00Z',
    ),
  ];
}

class SnapshotBridge extends FakeCockpitBridge {
  final controller = StreamController<Map<String, Object?>>.broadcast();
  @override
  Stream<Map<String, Object?>> get events => controller.stream;
}

void main() {
  testWidgets('render shareable app snapshots with fictional data', (
    tester,
  ) async {
    if (!autoUpdateGoldenFiles) return;
    const fontPath = String.fromEnvironment('SNAPSHOT_FONT');
    if (fontPath.isEmpty) {
      throw StateError(
        'Pass --dart-define=SNAPSHOT_FONT=/path/to/Roboto-Regular.ttf',
      );
    }
    await tester.runAsync(() async {
      final font = FontLoader('Roboto');
      font.addFont(
        Future.value(ByteData.sublistView(await File(fontPath).readAsBytes())),
      );
      await font.load();
      final icons = FontLoader('MaterialIcons');
      final fontDirectory = File(fontPath).parent.path;
      icons.addFont(
        Future.value(
          ByteData.sublistView(
            await File(
              '$fontDirectory/MaterialIcons-Regular.otf',
            ).readAsBytes(),
          ),
        ),
      );
      await icons.load();
    });
    tester.view.devicePixelRatio = 1;
    tester.view.physicalSize = const Size(430, 900);
    addTearDown(tester.view.resetDevicePixelRatio);
    addTearDown(tester.view.resetPhysicalSize);
    SharedPreferences.setMockInitialValues({
      'server_url': 'http://home-server:8820',
    });
    final bridge = SnapshotBridge();
    final api = SnapshotApi();
    final boundary = GlobalKey();
    await tester.pumpWidget(
      RepaintBoundary(
        key: boundary,
        child: MaterialApp(
          debugShowCheckedModeBanner: false,
          theme: buildCockpitTheme(),
          home: CockpitHomeScreen(bridge: bridge, apiClient: api),
        ),
      ),
    );
    await tester.pumpAndSettle();
    final images = <Uint8List>[];
    Future<void> capture(String name) async {
      expect(tester.takeException(), isNull);
      final render =
          boundary.currentContext!.findRenderObject()! as RenderRepaintBoundary;
      await tester.runAsync(() async {
        final img = await render.toImage(pixelRatio: 2);
        final bytes = (await img.toByteData(
          format: ui.ImageByteFormat.png,
        ))!.buffer.asUint8List();
        images.add(bytes);
        await File('../docs/screenshots/$name.png').writeAsBytes(bytes);
        img.dispose();
      });
    }

    bridge.controller.add({
      'type': 'state',
      'sessionActive': true,
      'wsConnected': true,
      'headsetConnected': true,
      'mode': 'capturing',
      'partial': 'What is the status of my weekend project?',
    });
    await tester.pumpAndSettle();
    expect(find.text('Listening… speak freely'), findsOneWidget);
    await capture('01-voice');
    await tester.tap(find.text('Inbox'));
    await tester.pumpAndSettle();
    await tester.tap(find.text('Your project briefing is ready'));
    await tester.pumpAndSettle();
    expect(find.text('Play'), findsOneWidget);
    await capture('02-inbox');
    await tester.tap(find.text('Settings'));
    await tester.pumpAndSettle();
    await capture('03-settings');
    await tester.pumpWidget(const SizedBox.shrink());
    await bridge.controller.close();
    api.dispose();
    tester.view.physicalSize = const Size(1600, 1200);
    await tester.pumpWidget(
      RepaintBoundary(
        key: boundary,
        child: MaterialApp(
          debugShowCheckedModeBanner: false,
          theme: buildCockpitTheme(),
          home: Scaffold(
            body: Padding(
              padding: const EdgeInsets.fromLTRB(72, 48, 72, 24),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  const Text(
                    'VOICE COCKPIT  /  PERSONAL VOICE TERMINAL',
                    style: TextStyle(
                      fontSize: 16,
                      letterSpacing: 3,
                      color: Color(0xFF38BDF8),
                    ),
                  ),
                  const SizedBox(height: 12),
                  const Text(
                    'Speak your mind. Keep your hands free.',
                    style: TextStyle(fontSize: 48, fontWeight: FontWeight.w700),
                  ),
                  const SizedBox(height: 8),
                  const Text(
                    'An Android companion for your home server. Talk, listen, and pick up results when you’re ready.',
                    style: TextStyle(fontSize: 21, color: Colors.white70),
                  ),
                  const SizedBox(height: 30),
                  Expanded(
                    child: Row(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        for (var i = 0; i < images.length; i++)
                          Expanded(
                            child: Padding(
                              padding: EdgeInsets.only(right: i == 2 ? 0 : 32),
                              child: Column(
                                crossAxisAlignment: CrossAxisAlignment.start,
                                children: [
                                  Text(
                                    [
                                      '01  /  JUST SPEAK',
                                      '02  /  LISTEN WHEN READY',
                                      '03  /  MAKE IT YOURS',
                                    ][i],
                                    style: const TextStyle(
                                      fontSize: 16,
                                      fontWeight: FontWeight.w600,
                                      letterSpacing: 1.4,
                                      color: Color(0xFF34D399),
                                    ),
                                  ),
                                  const SizedBox(height: 14),
                                  Expanded(
                                    child: Container(
                                      decoration: BoxDecoration(
                                        border: Border.all(
                                          color: const Color(0xFF334155),
                                          width: 2,
                                        ),
                                        borderRadius: BorderRadius.circular(26),
                                      ),
                                      clipBehavior: Clip.antiAlias,
                                      child: Image.memory(
                                        images[i],
                                        fit: BoxFit.contain,
                                      ),
                                    ),
                                  ),
                                ],
                              ),
                            ),
                          ),
                      ],
                    ),
                  ),
                  const SizedBox(height: 20),
                  const Text(
                    'Prototype • Actual Flutter UI snapshots with fictional demo data • Android client + self-hosted server',
                    style: TextStyle(fontSize: 15, color: Colors.white54),
                  ),
                ],
              ),
            ),
          ),
        ),
      ),
    );
    await tester.runAsync(() async {
      for (final bytes in images) {
        final codec = await ui.instantiateImageCodec(bytes);
        final frame = await codec.getNextFrame();
        frame.image.dispose();
        codec.dispose();
      }
    });
    await tester.pumpAndSettle();
    await capture('overview');
    await tester.pumpWidget(const SizedBox.shrink());
  });
}
