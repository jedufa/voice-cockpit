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

  Future<DeeperAiConfig> fetchDeeperAiConfig() async {
    final json = await _json('GET', '/settings/deeper-ai', timeoutSeconds: 30);
    return DeeperAiConfig.fromJson(json);
  }

  Future<DeeperAiConfig> refreshDeeperAiConfig() async {
    final json = await _json(
      'GET',
      '/settings/deeper-ai?refresh=true',
      timeoutSeconds: 30,
    );
    return DeeperAiConfig.fromJson(json);
  }

  Future<DeeperAiConfig> saveDeeperAiConfig({
    required String modelId,
    required String reasoningEffort,
  }) async {
    final json = await _json(
      'PUT',
      '/settings/deeper-ai',
      body: {'model_id': modelId, 'reasoning_effort': reasoningEffort},
      timeoutSeconds: 30,
    );
    return DeeperAiConfig.fromJson(json);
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

  Future<List<WorkerJob>> fetchActiveWorkers() async {
    final json = await _json('GET', '/workers?active_only=true&limit=100');
    return ((json['jobs'] as List?) ?? const [])
        .whereType<Map>()
        .map((r) => WorkerJob.fromJson(r.cast<String, Object?>()))
        .toList(growable: false);
  }

  Future<void> cancelWorker(String jobId) async {
    await _json(
      'POST',
      '/workers/${Uri.encodeComponent(jobId)}/cancel',
      body: const {},
    );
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
    int timeoutSeconds = 8,
  }) async {
    final uri = Uri.parse('$_baseUrl$path');
    final req = await _http
        .openUrl(method, uri)
        .timeout(const Duration(seconds: 6));
    req.headers.set(HttpHeaders.acceptHeader, 'application/json');
    if (body != null) {
      final bytes = utf8.encode(jsonEncode(body));
      req.headers.contentType = ContentType.json;
      req.contentLength = bytes.length;
      req.add(bytes);
    }
    final resp = await req.close().timeout(Duration(seconds: timeoutSeconds));
    final raw = await resp
        .transform(const Utf8Decoder(allowMalformed: true))
        .join();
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
