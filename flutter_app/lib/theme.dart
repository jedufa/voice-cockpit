import 'package:flutter/material.dart';

ThemeData buildCockpitTheme() {
  const bg = Color(0xFF0D1117);
  const surface = Color(0xFF161D26);
  const accent = Color(0xFF38BDF8);
  return ThemeData(
    useMaterial3: true,
    brightness: Brightness.dark,
    scaffoldBackgroundColor: bg,
    colorScheme: const ColorScheme.dark(
      primary: accent,
      secondary: Color(0xFF34D399),
      surface: surface,
      error: Color(0xFFF87171),
    ),
    cardTheme: CardThemeData(
      color: surface,
      elevation: 0,
      shape: RoundedRectangleBorder(
        borderRadius: BorderRadius.circular(14),
        side: const BorderSide(color: Color(0xFF263241)),
      ),
    ),
    appBarTheme: const AppBarTheme(
      backgroundColor: bg,
      elevation: 0,
      centerTitle: false,
    ),
    navigationBarTheme: NavigationBarThemeData(
      backgroundColor: const Color(0xFF111821),
      indicatorColor: accent.withValues(alpha: 0.2),
    ),
  );
}
