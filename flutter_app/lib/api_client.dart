import 'dart:convert';
import 'dart:io';

import 'models.dart';

String normalizeServerUrl(String raw) {
  var value = raw.trim();
  if (value.isEmpty) return 'http://localhost:8820';
  if (!value.startsWith('http://') && !value.startsWith('https://')) {
    value = 'http://$value';
  }
  while (value.endsWith('/')) {
    value = value.substring(0, value.length - 1);
  }
  return value;
}

class CockpitApiClient {
  CockpitApiClient({required String baseUrl})
    : _baseUrl = normalizeServerUrl(baseUrl);

  String _baseUrl;
  final HttpClient _http = HttpClient()
    ..connectionTimeout = const Duration(seconds: 4)
    ..idleTimeout = const Duration(seconds: 20);

  String get baseUrl => _baseUrl;

  void setBaseUrl(String url) {
    _baseUrl = normalizeServerUrl(url);
  }

  Future<CockpitHealth> checkHealth() async {
    try {
      final json = await _json('GET', '/health');
      return CockpitHealth.fromJson(json);
    } catch (e) {
      return CockpitHealth(ok: false, error: '$e');
    }
  }

  Future<List<InboxItem>> fetchInbox({bool includeArchived = false}) async {
    final json = await _json(
      'GET',
      '/inbox?include_archived=${includeArchived ? 'true' : 'false'}',
    );
    final rows = (json['items'] as List?) ?? const [];
    return rows
        .whereType<Map>()
        .map((r) => InboxItem.fromJson(r.cast<String, Object?>()))
        .toList(growable: false);
  }

  Future<void> archiveInbox(int id) async {
    await _json('POST', '/inbox/$id/archive', body: const {});
  }

  Future<List<FlightRecord>> fetchFlightRecorder() async {
    final json = await _json('GET', '/flight-recorder?limit=40');
    final rows = (json['records'] as List?) ?? const [];
    return rows
        .whereType<Map>()
        .map((r) => FlightRecord.fromJson(r.cast<String, Object?>()))
        .toList(growable: false);
  }

  Future<CorrectionsSnapshot> fetchCorrections() async {
    final json = await _json('GET', '/corrections');
    return CorrectionsSnapshot.fromJson(json);
  }

  Future<CorrectionsSnapshot> saveRulesMarkdown(String markdown) async {
    final json = await _json(
      'PUT',
      '/corrections/rules',
      body: {'rules_markdown': markdown},
    );
    return CorrectionsSnapshot.fromJson(json);
  }

  Future<CorrectionsSnapshot> saveVocabText(String vocabText) async {
    final json = await _json(
      'POST',
      '/corrections/vocab',
      body: {'vocab_text': vocabText},
    );
    return CorrectionsSnapshot.fromJson(json);
  }

  Future<ApkManifestInfo?> fetchApkManifest() async {
    try {
      final json = await _json('GET', '/apk/manifest');
      return ApkManifestInfo.fromJson(json);
    } catch (_) {
      return null;
    }
  }

  Future<Map<String, Object?>> _json(
    String method,
    String path, {
    Map<String, Object?>? body,
  }) async {
    final uri = Uri.parse('$_baseUrl$path');
    final req = await _http.openUrl(method, uri).timeout(const Duration(seconds: 6));
    req.headers.set(HttpHeaders.acceptHeader, 'application/json');
    if (body != null) {
      final bytes = utf8.encode(jsonEncode(body));
      req.headers.contentType = ContentType.json;
      req.contentLength = bytes.length;
      req.add(bytes);
    }
    final resp = await req.close().timeout(const Duration(seconds: 8));
    final raw = await resp.transform(const Utf8Decoder(allowMalformed: true)).join();
    if (resp.statusCode < 200 || resp.statusCode >= 300) {
      throw HttpException('HTTP ${resp.statusCode}: $raw');
    }
    if (raw.trim().isEmpty) return const {};
    final decoded = jsonDecode(raw);
    return decoded is Map ? decoded.cast<String, Object?>() : const {};
  }

  void dispose() {
    _http.close(force: true);
  }
}
