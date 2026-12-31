class WorkerJob {
  const WorkerJob({
    required this.id,
    required this.name,
    required this.startedAt,
    this.progress = '',
  });

  final String id;
  final String name;
  final DateTime startedAt;
  final String progress;

  factory WorkerJob.fromJson(Map<String, Object?> json) => WorkerJob(
    id: json['job_id'].toString(),
    name: (json['task_name'] ?? 'Background task').toString(),
    startedAt:
        DateTime.tryParse((json['created_at'] ?? '').toString()) ??
        DateTime.now(),
    progress: (json['progress'] ?? '').toString(),
  );
}

class CockpitHealth {
  const CockpitHealth({
    required this.ok,
    this.sttReady = false,
    this.sttEngine = '',
    this.ttsReady = false,
    this.ttsEngine = '',
    this.routerProvider = '',
    this.routerModel = '',
    this.agyAvailable = false,
    this.activeWorkers = 0,
    this.pendingInbox = 0,
    this.error = '',
  });

  final bool ok;
  final bool sttReady;
  final String sttEngine;
  final bool ttsReady;
  final String ttsEngine;
  final String routerProvider;
  final String routerModel;
  final bool agyAvailable;
  final int activeWorkers;
  final int pendingInbox;
  final String error;

  factory CockpitHealth.fromJson(Map<String, Object?> json) => CockpitHealth(
    ok: json['ok'] == true,
    sttReady: json['stt_ready'] == true,
    sttEngine: (json['stt_engine'] ?? '').toString(),
    ttsReady: json['tts_ready'] == true,
    ttsEngine: (json['tts_engine'] ?? '').toString(),
    routerProvider: (json['router_provider'] ?? '').toString(),
    routerModel: (json['router_model'] ?? '').toString(),
    agyAvailable: json['agy_available'] == true,
    activeWorkers: (json['active_workers'] as num?)?.toInt() ?? 0,
    pendingInbox: (json['pending_inbox'] as num?)?.toInt() ?? 0,
  );
}

class DeeperAiModelOption {
  const DeeperAiModelOption({
    required this.id,
    required this.label,
    this.backend = '',
    this.model = '',
    this.effort = '',
  });

  final String id;
  final String label;
  final String backend;
  final String model;
  final String effort;

  factory DeeperAiModelOption.fromJson(Map<String, Object?> json) =>
      DeeperAiModelOption(
        id: (json['id'] ?? '').toString(),
        label: (json['label'] ?? json['id'] ?? '').toString(),
        backend: (json['backend'] ?? '').toString(),
        model: (json['model'] ?? '').toString(),
        effort: (json['effort'] ?? '').toString(),
      );
}

class DeeperAiConfig {
  const DeeperAiConfig({
    required this.modelId,
    required this.reasoningEffort,
    required this.modelOptions,
    required this.reasoningEfforts,
  });

  final String modelId;
  final String reasoningEffort;
  final List<DeeperAiModelOption> modelOptions;
  final List<String> reasoningEfforts;

  factory DeeperAiConfig.fromJson(Map<String, Object?> json) => DeeperAiConfig(
    modelId: (json['model_id'] ?? 'codex:gpt-6.1-sol:high').toString(),
    reasoningEffort: (json['reasoning_effort'] ?? 'high').toString(),
    modelOptions: ((json['model_options'] as List?) ?? const [])
        .whereType<Map>()
        .map((row) => DeeperAiModelOption.fromJson(row.cast<String, Object?>()))
        .toList(growable: false),
    reasoningEfforts: ((json['reasoning_efforts'] as List?) ?? const [])
        .map((value) => value.toString())
        .toList(growable: false),
  );
}

class InboxItem {
  const InboxItem({
    required this.id,
    required this.taskName,
    required this.headline,
    required this.briefingText,
    required this.fullText,
    required this.status,
    required this.priority,
    required this.audioUrl,
    required this.createdAt,
  });

  final int id;
  final String taskName;
  final String headline;
  final String briefingText;
  final String fullText;
  final String status;
  final String priority;
  final String audioUrl;
  final String createdAt;

  factory InboxItem.fromJson(Map<String, Object?> json) => InboxItem(
    id: (json['id'] as num?)?.toInt() ?? 0,
    taskName: (json['task_name'] ?? '').toString(),
    headline: (json['headline'] ?? '').toString(),
    briefingText: (json['briefing_text'] ?? '').toString(),
    fullText: (json['full_text'] ?? '').toString(),
    status: (json['status'] ?? 'pending').toString(),
    priority: (json['priority'] ?? 'normal').toString(),
    audioUrl: (json['audio_url'] ?? '').toString(),
    createdAt: (json['created_at'] ?? '').toString(),
  );

  Map<String, Object?> toServiceMap() => {
    'id': id.toString(),
    'headline': headline,
    'audio_url': audioUrl,
  };
}

class FlightRecord {
  const FlightRecord({
    required this.id,
    required this.captureId,
    required this.transcript,
    required this.lane,
    required this.sttMs,
    required this.routerMs,
    required this.ttsFirstMs,
    required this.totalMs,
    required this.error,
  });

  final int id;
  final String captureId;
  final String transcript;
  final String lane;
  final double sttMs;
  final double routerMs;
  final double ttsFirstMs;
  final double totalMs;
  final String error;

  factory FlightRecord.fromJson(Map<String, Object?> json) => FlightRecord(
    id: (json['id'] as num?)?.toInt() ?? 0,
    captureId: (json['capture_id'] ?? '').toString(),
    transcript: (json['transcript'] ?? '').toString(),
    lane: (json['lane'] ?? '').toString(),
    sttMs: (json['stt_ms'] as num?)?.toDouble() ?? 0,
    routerMs: (json['router_ms'] as num?)?.toDouble() ?? 0,
    ttsFirstMs: (json['tts_first_ms'] as num?)?.toDouble() ?? 0,
    totalMs: (json['total_ms'] as num?)?.toDouble() ?? 0,
    error: (json['error'] ?? '').toString(),
  );
}

class CorrectionsSnapshot {
  const CorrectionsSnapshot({
    required this.vocabText,
    required this.rulesMarkdown,
    required this.rulesCount,
    required this.vocabCount,
  });

  final String vocabText;
  final String rulesMarkdown;
  final int rulesCount;
  final int vocabCount;

  factory CorrectionsSnapshot.fromJson(Map<String, Object?> json) {
    final rules = (json['rules'] as List?) ?? const [];
    final vocab = (json['vocab'] as List?) ?? const [];
    return CorrectionsSnapshot(
      vocabText: (json['vocab_text'] ?? '').toString(),
      rulesMarkdown: (json['rules_markdown'] ?? '').toString(),
      rulesCount: rules.length,
      vocabCount: vocab.length,
    );
  }
}

class ApkManifestInfo {
  const ApkManifestInfo({
    required this.available,
    this.buildId = '',
    this.sizeBytes = 0,
    this.builtAt = '',
  });

  final bool available;
  final String buildId;
  final int sizeBytes;
  final String builtAt;

  factory ApkManifestInfo.fromJson(Map<String, Object?> json) =>
      ApkManifestInfo(
        available: json['available'] == true,
        buildId: (json['build_id'] ?? '').toString(),
        sizeBytes: (json['size_bytes'] as num?)?.toInt() ?? 0,
        builtAt: (json['built_at'] ?? '').toString(),
      );
}

class ReflexPhrases {
  const ReflexPhrases({
    this.wake = 'hey cockpit',
    this.stop = 'stop now',
    this.next = 'skip next',
    this.sendIt = 'send it',
    this.cancel = 'cancel it',
  });

  final String wake;
  final String stop;
  final String next;
  final String sendIt;
  final String cancel;

  Map<String, String> toMap() => {
    'wake': wake,
    'stop': stop,
    'next': next,
    'sendIt': sendIt,
    'cancel': cancel,
  };
}
