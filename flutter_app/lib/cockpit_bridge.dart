import 'dart:async';

import 'package:flutter/services.dart';

import 'models.dart';

abstract class CockpitBridge {
  Stream<Map<String, Object?>> get events;
  Future<bool> requestPermissions();
  Future<void> startSession(String serverUrl);
  Future<void> stopSession();
  Future<void> setServerUrl(String serverUrl);
  Future<void> startCapture();
  Future<void> stopCapture({bool send = true});
  Future<void> sendTextCommand(String text);
  Future<void> playCue(String cue);
  Future<void> playInboxAudio(String itemId, String audioUrl, String headline);
  Future<void> stopPlayback();
  Future<void> seekPlayback(int deltaSec);
  Future<void> playNextInbox();
  Future<void> syncInboxQueue(List<InboxItem> items);
  Future<void> setPhrases(ReflexPhrases phrases);
  Future<void> setCaptureOptions({
    required bool autoSendOnSilence,
    required int silenceAutoSendSec,
    required bool handsFreeLoop,
    required bool allowSpeakerKnocks,
  });
  Future<Map<String, Object?>> runAudioRouteSpike();
  Future<void> runVpnPingProbe();
  Future<void> runAudioFocusSpike();
  Future<Map<String, Object?>> getDiagnostics();
}

class NativeCockpitBridge implements CockpitBridge {
  NativeCockpitBridge();

  static const _control = MethodChannel('voice_cockpit/control');
  static const _eventChannel = EventChannel('voice_cockpit/events');

  Stream<Map<String, Object?>>? _cachedStream;

  @override
  Stream<Map<String, Object?>> get events {
    _cachedStream ??= _eventChannel.receiveBroadcastStream().map((raw) {
      if (raw is Map) {
        return raw.map((k, v) => MapEntry(k.toString(), v));
      }
      return const <String, Object?>{};
    });
    return _cachedStream!;
  }

  @override
  Future<bool> requestPermissions() async {
    try {
      return (await _control.invokeMethod<bool>('requestPermissions')) == true;
    } catch (_) {
      return false;
    }
  }

  @override
  Future<void> startSession(String serverUrl) =>
      _control.invokeMethod<void>('startSession', {'serverUrl': serverUrl});

  @override
  Future<void> stopSession() => _control.invokeMethod<void>('stopSession');

  @override
  Future<void> setServerUrl(String serverUrl) =>
      _control.invokeMethod<void>('setServerUrl', {'serverUrl': serverUrl});

  @override
  Future<void> startCapture() => _control.invokeMethod<void>('startCapture');

  @override
  Future<void> stopCapture({bool send = true}) =>
      _control.invokeMethod<void>('stopCapture', {'send': send});

  @override
  Future<void> sendTextCommand(String text) =>
      _control.invokeMethod<void>('sendTextCommand', {'text': text});

  @override
  Future<void> playCue(String cue) =>
      _control.invokeMethod<void>('playCue', {'cue': cue});

  @override
  Future<void> playInboxAudio(String itemId, String audioUrl, String headline) =>
      _control.invokeMethod<void>('playInboxAudio', {
        'itemId': itemId,
        'audioUrl': audioUrl,
        'headline': headline,
      });

  @override
  Future<void> stopPlayback() => _control.invokeMethod<void>('stopPlayback');

  @override
  Future<void> seekPlayback(int deltaSec) =>
      _control.invokeMethod<void>('seekPlayback', {'deltaSec': deltaSec});

  @override
  Future<void> playNextInbox() => _control.invokeMethod<void>('playNextInbox');

  @override
  Future<void> syncInboxQueue(List<InboxItem> items) =>
      _control.invokeMethod<void>('syncInboxQueue', {
        'items': items.map((e) => e.toServiceMap()).toList(growable: false),
      });

  @override
  Future<void> setPhrases(ReflexPhrases phrases) =>
      _control.invokeMethod<void>('setPhrases', {'phrases': phrases.toMap()});

  @override
  Future<void> setCaptureOptions({
    required bool autoSendOnSilence,
    required int silenceAutoSendSec,
    required bool handsFreeLoop,
    required bool allowSpeakerKnocks,
  }) => _control.invokeMethod<void>('setCaptureOptions', {
    'autoSendOnSilence': autoSendOnSilence,
    'silenceAutoSendSec': silenceAutoSendSec,
    'handsFreeLoop': handsFreeLoop,
    'allowSpeakerKnocks': allowSpeakerKnocks,
  });

  @override
  Future<Map<String, Object?>> runAudioRouteSpike() async {
    final raw = await _control.invokeMapMethod<String, dynamic>('runAudioRouteSpike');
    return raw?.map((k, v) => MapEntry(k, v)) ?? const {};
  }

  @override
  Future<void> runVpnPingProbe() =>
      _control.invokeMethod<void>('runVpnPingProbe');

  @override
  Future<void> runAudioFocusSpike() =>
      _control.invokeMethod<void>('runAudioFocusSpike');

  @override
  Future<Map<String, Object?>> getDiagnostics() async {
    final raw = await _control.invokeMapMethod<String, dynamic>('getDiagnostics');
    return raw?.map((k, v) => MapEntry(k, v)) ?? const {};
  }
}
