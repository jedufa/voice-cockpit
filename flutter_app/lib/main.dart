import 'package:flutter/material.dart';

import 'cockpit_bridge.dart';
import 'cockpit_screen.dart';
import 'theme.dart';

void main() {
  WidgetsFlutterBinding.ensureInitialized();
  runApp(VoiceCockpitApp(bridge: NativeCockpitBridge()));
}

class VoiceCockpitApp extends StatelessWidget {
  const VoiceCockpitApp({super.key, required this.bridge});

  final CockpitBridge bridge;

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'Voice Cockpit',
      debugShowCheckedModeBanner: false,
      theme: buildCockpitTheme(),
      home: CockpitHomeScreen(bridge: bridge),
    );
  }
}
