import 'dart:async';

import 'package:flutter/material.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:url_launcher/url_launcher.dart';

import 'api_client.dart';
import 'cockpit_bridge.dart';
import 'models.dart';

const String kDefaultServerUrl = String.fromEnvironment(
  'VOICE_COCKPIT_SERVER_URL',
  defaultValue: 'http://localhost:8820',
);
const String kBuildId = String.fromEnvironment(
  'VOICE_COCKPIT_BUILD_ID',
  defaultValue: 'dev',
);

class CockpitHomeScreen extends StatefulWidget {
  const CockpitHomeScreen({super.key, required this.bridge, this.apiClient});

  final CockpitBridge bridge;
  final CockpitApiClient? apiClient;

  @override
  State<CockpitHomeScreen> createState() => _CockpitHomeScreenState();
}

class _CockpitHomeScreenState extends State<CockpitHomeScreen>
    with WidgetsBindingObserver {
  int _tab = 0;
  late CockpitApiClient _api;
  StreamSubscription<Map<String, Object?>>? _sub;
  Timer? _manifestTimer;
  Timer? _workerTimer;
  bool _refreshingWorkers = false;
  int _workerVersion = 0;
  final Set<String> _cancellingWorkers = {};
  bool _workerStatusUnavailable = false;
  final Map<String, WorkerJob> _activeWorkers = {};
  String get _activeWorkerName =>
      _activeWorkers.values.map((job) => job.name).join(', ');

  final _urlCtrl = TextEditingController(text: kDefaultServerUrl);
  final _cmdCtrl = TextEditingController();
  final _vocabCtrl = TextEditingController();
  final _rulesCtrl = TextEditingController();
  final _phraseCtrls = <String, TextEditingController>{
    'wake': TextEditingController(text: 'hey cockpit'),
    'stop': TextEditingController(text: 'stop now'),
    'next': TextEditingController(text: 'skip next'),
    'sendIt': TextEditingController(text: 'send it'),
    'cancel': TextEditingController(text: 'cancel it'),
  };

  bool _developerMode = false;
  bool _sessionActive = false;
  bool _wsConnected = false;
  bool _headsetConnected = false;
  bool _playbackMicListening = false;
  String? _microphoneInput;
  bool _handsFreeLoop = true;
  bool _autoSendOnSilence = true;
  int _silenceAutoSendSec = 10;
  bool _allowSpeakerKnocks = true;
  String _mode = 'idle';
  String? _playingItemId;
  int _outboxCount = 0;
  int? _lastRttMs;
  String _partial = '';
  String _lastReply = '';
  String _statusNotice = '';
  String _spikeReport = '';
  final List<String> _eventLog = [];

  CockpitHealth? _health;
  DeeperAiConfig? _deeperAiConfig;
  String _deeperModelId = 'codex:gpt-6.1-sol:high';
  String _deeperReasoningEffort = 'high';
  bool _refreshingDeeperAi = false;
  bool _savingDeeperAi = false;
  List<InboxItem> _inbox = const [];
  List<FlightRecord> _flights = const [];
  ApkManifestInfo? _manifest;
  bool _loading = false;

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
    _api = widget.apiClient ?? CockpitApiClient(baseUrl: kDefaultServerUrl);
    _sub = widget.bridge.events.listen(_handleBridgeEvent);
    _manifestTimer = Timer.periodic(
      const Duration(seconds: 60),
      (_) => unawaited(_refreshManifestOnly()),
    );
    _workerTimer = Timer.periodic(
      const Duration(seconds: 5),
      (_) => unawaited(_refreshWorkers()),
    );
    unawaited(_initPrefsAndRefresh());
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    if (state == AppLifecycleState.resumed) {
      unawaited(_refreshManifestOnly());
      unawaited(_refreshWorkers());
    }
  }

  Future<void> _refreshWorkers() async {
    if (_refreshingWorkers) return;
    _refreshingWorkers = true;
    final version = _workerVersion;
    try {
      final workers = await _api.fetchActiveWorkers();
      if (!mounted) return;
      if (version != _workerVersion) return;
      setState(() {
        _activeWorkers
          ..clear()
          ..addEntries(workers.map((job) => MapEntry(job.id, job)));
        _workerStatusUnavailable = false;
      });
    } catch (_) {
      if (mounted) setState(() => _workerStatusUnavailable = true);
    } finally {
      _refreshingWorkers = false;
    }
  }

  Future<void> _refreshManifestOnly() async {
    final manifest = await _api.fetchApkManifest();
    if (!mounted || manifest == null) return;
    setState(() => _manifest = manifest);
  }

  Future<void> _pushCaptureOptions() async {
    await widget.bridge.setCaptureOptions(
      autoSendOnSilence: _autoSendOnSilence,
      silenceAutoSendSec: _silenceAutoSendSec,
      handsFreeLoop: _handsFreeLoop,
      allowSpeakerKnocks: _allowSpeakerKnocks,
    );
  }

  Future<void> _openUpdatePage() async {
    await launchUrl(
      Uri.parse('${_api.baseUrl}/update'),
      mode: LaunchMode.externalApplication,
    );
  }

  Future<void> _initPrefsAndRefresh() async {
    final prefs = await SharedPreferences.getInstance();
    final savedUrl = prefs.getString('server_url') ?? kDefaultServerUrl;
    _urlCtrl.text = savedUrl;
    _api.setBaseUrl(savedUrl);
    for (final entry in _phraseCtrls.entries) {
      final saved = prefs.getString('phrase_${entry.key}');
      if (saved != null && saved.isNotEmpty) {
        entry.value.text = saved;
      }
    }
    _developerMode = prefs.getBool('developer_mode') ?? false;
    _handsFreeLoop = prefs.getBool('hands_free_loop') ?? true;
    _autoSendOnSilence = prefs.getBool('auto_send_on_silence') ?? true;
    _silenceAutoSendSec = (prefs.getInt('silence_auto_send_sec') ?? 10).clamp(
      2,
      20,
    );
    _allowSpeakerKnocks = prefs.getBool('allow_speaker_knocks') ?? true;
    final phrases = ReflexPhrases(
      wake: _phraseCtrls['wake']!.text.trim(),
      stop: _phraseCtrls['stop']!.text.trim(),
      next: _phraseCtrls['next']!.text.trim(),
      sendIt: _phraseCtrls['sendIt']!.text.trim(),
      cancel: _phraseCtrls['cancel']!.text.trim(),
    );
    await widget.bridge.setServerUrl(savedUrl);
    await widget.bridge.setPhrases(phrases);
    await _pushCaptureOptions();
    await _refreshAll();
  }

  void _handleBridgeEvent(Map<String, Object?> evt) {
    if (!mounted) return;
    final type = (evt['type'] ?? '').toString();
    var shouldRefresh = false;
    setState(() {
      if (type == 'state') {
        _sessionActive = evt['sessionActive'] == true;
        _wsConnected = evt['wsConnected'] == true;
        _headsetConnected = evt['headsetConnected'] == true;
        _playbackMicListening = evt['playbackMicListening'] == true;
        _microphoneInput = evt['microphoneInput'] as String?;
        _mode = (evt['mode'] ?? 'idle').toString();
        _playingItemId = evt['currentItemId'] as String?;
        _outboxCount = (evt['outboxCount'] as num?)?.toInt() ?? 0;
        _lastRttMs = (evt['lastRttMs'] as num?)?.toInt();
        final p = (evt['partial'] ?? '').toString();
        if (p.isNotEmpty) _partial = p;
        final r = (evt['reply'] ?? '').toString();
        if (r.isNotEmpty) _lastReply = r;
        if (evt['reason'] == 'ws_connected') shouldRefresh = true;
      } else if (type == 'hello' || type == 'inbox_sync') {
        shouldRefresh = true;
      } else if (type == 'worker_started') {
        _workerVersion++;
        final id = (evt['jobId'] ?? '').toString();
        _activeWorkers[id] = WorkerJob(
          id: id,
          name: (evt['taskName'] ?? 'Background task').toString(),
          startedAt: DateTime.now(),
        );
        _statusNotice = 'Working: $_activeWorkerName';
      } else if (type == 'partial') {
        _partial = (evt['text'] ?? '').toString();
      } else if (type == 'reply') {
        _lastReply = (evt['text'] ?? '').toString();
      } else if (type == 'notice' || type == 'error') {
        _statusNotice = (evt['message'] ?? '').toString();
      } else if (type == 'turn_result') {
        _lastReply = (evt['reply'] ?? '').toString();
        _statusNotice =
            'Lane ${evt['lane']} • ${(evt['totalMs'] as num?)?.round() ?? 0} ms';
        shouldRefresh = true;
      } else if (type == 'inbox_knock') {
        _statusNotice = 'Inbox knock: ${evt['headline']}';
        shouldRefresh = true;
      } else if (type == 'confirm_prompt') {
        _statusNotice = (evt['promptText'] ?? 'Confirmation required').toString();
      } else if (type == 'confirm_result') {
        _statusNotice = (evt['summary'] ?? evt['status'] ?? '').toString();
        shouldRefresh = true;
      } else if (type == 'alert') {
        final task = (evt['taskName'] ?? '').toString();
        final msg = (evt['message'] ?? '').toString();
        _statusNotice = task.isNotEmpty ? '$task: $msg' : msg;
        shouldRefresh = true;
      } else if (type == 'watchdog_timeout') {
        _statusNotice = '1s watchdog triggered: ${evt['reason']}';
      } else if (type == 'media_button' || type == 'focus') {
        _eventLog.insert(0, '$type: ${evt['event']}');
        if (_eventLog.length > 20) _eventLog.removeLast();
      }
    });
    if (shouldRefresh) {
      unawaited(_refreshFlightsAndInbox());
    }
  }

  Future<void> _refreshAll() async {
    if (!mounted) return;
    setState(() => _loading = true);
    unawaited(_refreshWorkers());
    final health = await _api.checkHealth();
    DeeperAiConfig? deeperAiConfig = _deeperAiConfig;
    List<InboxItem> inbox = _inbox;
    List<FlightRecord> flights = _flights;
    ApkManifestInfo? manifest = _manifest;
    if (health.ok) {
      try {
        deeperAiConfig = await _api.fetchDeeperAiConfig();
      } catch (_) {}
      try {
        inbox = await _api.fetchInbox();
        await widget.bridge.syncInboxQueue(inbox);
      } catch (_) {}
      try {
        flights = await _api.fetchFlightRecorder();
      } catch (_) {}
      try {
        final corr = await _api.fetchCorrections();
        _vocabCtrl.text = corr.vocabText;
        _rulesCtrl.text = corr.rulesMarkdown;
      } catch (_) {}
      manifest = await _api.fetchApkManifest();
    }
    if (!mounted) return;
    setState(() {
      _health = health;
      _deeperAiConfig = deeperAiConfig;
      if (deeperAiConfig != null) {
        _deeperModelId = deeperAiConfig.modelId;
        _deeperReasoningEffort = deeperAiConfig.reasoningEffort;
      }
      _inbox = inbox;
      _flights = flights;
      _manifest = manifest;
      _loading = false;
    });
  }

  Future<void> _refreshFlightsAndInbox() async {
    unawaited(_refreshWorkers());
    try {
      final inbox = await _api.fetchInbox();
      final flights = await _api.fetchFlightRecorder();
      await widget.bridge.syncInboxQueue(inbox);
      if (!mounted) return;
      setState(() {
        _inbox = inbox;
        _flights = flights;
      });
    } catch (_) {}
  }

  Future<void> _saveSettings() async {
    final normalized = normalizeServerUrl(_urlCtrl.text);
    _urlCtrl.text = normalized;
    _api.setBaseUrl(normalized);
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString('server_url', normalized);
    final phrases = ReflexPhrases(
      wake: _phraseCtrls['wake']!.text.trim(),
      stop: _phraseCtrls['stop']!.text.trim(),
      next: _phraseCtrls['next']!.text.trim(),
      sendIt: _phraseCtrls['sendIt']!.text.trim(),
      cancel: _phraseCtrls['cancel']!.text.trim(),
    );
    for (final entry in phrases.toMap().entries) {
      await prefs.setString('phrase_${entry.key}', entry.value);
    }
    await widget.bridge.setServerUrl(normalized);
    await widget.bridge.setPhrases(phrases);
    await _refreshAll();
    if (mounted) {
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Saved server URL and 5 local phrases')),
      );
    }
  }

  Future<void> _saveDeeperAiSettings({
    required String modelId,
    required String reasoningEffort,
  }) async {
    setState(() => _savingDeeperAi = true);
    try {
      final saved = await _api.saveDeeperAiConfig(
        modelId: modelId,
        reasoningEffort: reasoningEffort,
      );
      if (!mounted) return;
      setState(() {
        _deeperAiConfig = saved;
        _deeperModelId = saved.modelId;
        _deeperReasoningEffort = saved.reasoningEffort;
      });
      ScaffoldMessenger.of(context).showSnackBar(
        const SnackBar(content: Text('Saved deeper AI configuration')),
      );
    } catch (error) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(
          content: Text('Could not save deeper AI configuration: $error'),
        ),
      );
    } finally {
      if (mounted) setState(() => _savingDeeperAi = false);
    }
  }

  Future<void> _refreshDeeperAiChoices() async {
    setState(() => _refreshingDeeperAi = true);
    try {
      final refreshed = await _api.refreshDeeperAiConfig();
      if (!mounted) return;
      setState(() {
        _deeperAiConfig = refreshed;
        _deeperModelId = refreshed.modelId;
        _deeperReasoningEffort = refreshed.reasoningEffort;
      });
    } catch (error) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Could not refresh model choices: $error')),
      );
    } finally {
      if (mounted) setState(() => _refreshingDeeperAi = false);
    }
  }

  bool get _hasNewerApk {
    final m = _manifest;
    if (m == null || !m.available || m.buildId.isEmpty) return false;
    return m.buildId != kBuildId;
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    _manifestTimer?.cancel();
    _workerTimer?.cancel();
    _sub?.cancel();
    _urlCtrl.dispose();
    _cmdCtrl.dispose();
    _vocabCtrl.dispose();
    _rulesCtrl.dispose();
    for (final c in _phraseCtrls.values) {
      c.dispose();
    }
    if (widget.apiClient == null) {
      _api.dispose();
    }
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final isSettingsTab = _developerMode ? _tab == 3 : _tab == 2;
    final body = _developerMode
        ? switch (_tab) {
            0 => _buildCockpitTab(),
            1 => _buildInboxTab(),
            2 => _buildDiagnosticsTab(),
            _ => _buildSettingsTab(),
          }
        : switch (_tab) {
            0 => _buildSimpleVoiceTab(),
            1 => _buildInboxTab(),
            _ => _buildSettingsTab(),
          };
    final destinations = <NavigationDestination>[
      NavigationDestination(
        icon: const Icon(Icons.mic),
        label: _developerMode ? 'Cockpit' : 'Voice',
      ),
      NavigationDestination(
        icon: Badge(
          isLabelVisible: _inbox.isNotEmpty,
          label: Text('${_inbox.length}'),
          child: const Icon(Icons.inbox),
        ),
        label: 'Inbox',
      ),
      if (_developerMode)
        const NavigationDestination(
          icon: Icon(Icons.speed),
          label: 'Diagnostics',
        ),
      NavigationDestination(
        icon: Badge(
          isLabelVisible: _hasNewerApk,
          child: const Icon(Icons.settings),
        ),
        label: 'Settings',
      ),
    ];
    return Scaffold(
      appBar: AppBar(
        title: const Text('Voice Cockpit'),
        actions: [
          if (_mode == 'playing')
            Padding(
              padding: const EdgeInsets.only(right: 6),
              child: FilledButton.icon(
                style: FilledButton.styleFrom(
                  backgroundColor: Colors.redAccent,
                  foregroundColor: Colors.white,
                  visualDensity: VisualDensity.compact,
                ),
                onPressed: () => widget.bridge.stopPlayback(),
                icon: const Icon(Icons.stop, size: 18),
                label: const Text('Stop'),
              ),
            ),
          if (_hasNewerApk)
            IconButton(
              key: const Key('apk-update-light'),
              tooltip: 'APK update available — tap to install',
              onPressed: _openUpdatePage,
              icon: Stack(
                clipBehavior: Clip.none,
                children: [
                  const Icon(Icons.system_update, color: Color(0xFF34D399)),
                  Positioned(
                    right: -2,
                    top: -2,
                    child: Container(
                      width: 9,
                      height: 9,
                      decoration: BoxDecoration(
                        color: const Color(0xFF34D399),
                        shape: BoxShape.circle,
                        boxShadow: [
                          BoxShadow(
                            color: const Color(
                              0xFF34D399,
                            ).withValues(alpha: 0.75),
                            blurRadius: 6,
                            spreadRadius: 1,
                          ),
                        ],
                      ),
                    ),
                  ),
                ],
              ),
            ),
          if (isSettingsTab)
            IconButton(
              key: const Key('appbar-guide-button'),
              icon: const Icon(Icons.help_outline),
              tooltip: 'Quick User Guide',
              onPressed: _showUserGuideSheet,
            ),
          Tooltip(
            message: _wsConnected
                ? 'WebSocket live'
                : (_health?.ok == true
                      ? 'Server reachable (WS idle)'
                      : 'Offline'),
            child: Padding(
              padding: const EdgeInsets.symmetric(horizontal: 6),
              child: Center(
                child: Container(
                  key: const Key('connection-dot'),
                  width: 9,
                  height: 9,
                  decoration: BoxDecoration(
                    color: _wsConnected
                        ? const Color(0xFF34D399)
                        : (_health?.ok == true
                              ? Colors.amberAccent
                              : Colors.redAccent),
                    shape: BoxShape.circle,
                  ),
                ),
              ),
            ),
          ),
          if (_loading)
            const Padding(
              padding: EdgeInsets.symmetric(horizontal: 12),
              child: SizedBox(
                width: 18,
                height: 18,
                child: CircularProgressIndicator(strokeWidth: 2),
              ),
            )
          else
            IconButton(
              icon: const Icon(Icons.refresh),
              tooltip: 'Refresh server state',
              onPressed: _refreshAll,
            ),
        ],
      ),
      body: SafeArea(
        child: Column(
          children: [
            if (_activeWorkers.isNotEmpty) _buildWorkerStatus(),
            Expanded(child: body),
          ],
        ),
      ),
      bottomNavigationBar: NavigationBar(
        selectedIndex: _tab.clamp(0, destinations.length - 1),
        onDestinationSelected: (idx) {
          setState(() => _tab = idx);
          if (idx == 1 || (_developerMode && idx == 2)) {
            unawaited(_refreshFlightsAndInbox());
          }
        },
        destinations: destinations,
      ),
    );
  }

  String _simpleStatusLabel() {
    if (_mode == 'playing') {
      return _playbackMicListening
          ? 'Speaking… say “stop” or “pause”'
          : 'Speaking…';
    }
    if (_activeWorkerName.isNotEmpty &&
        _mode != 'capturing' &&
        _mode != 'playing' &&
        _mode != 'reply_window') {
      return 'Working on $_activeWorkerName…';
    }
    if (!_sessionActive) {
      return 'Tap to activate';
    }
    return switch (_mode) {
      'capturing' => 'Listening… speak freely',
      'reply_window' => 'Listening for your reply…',
      'shutdown_prompt' => 'Say "keep listening" to stay active',
      _ => 'Active — tap to speak',
    };
  }

  Future<void> _showWorkerActions() async {
    final jobs = _activeWorkers.values.toList();
    final job = await showModalBottomSheet<WorkerJob>(
      context: context,
      useSafeArea: true,
      showDragHandle: true,
      builder: (ctx) => SingleChildScrollView(
        padding: const EdgeInsets.fromLTRB(20, 4, 20, 28),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text('Remote work', style: Theme.of(ctx).textTheme.titleLarge),
            const SizedBox(height: 8),
            for (final job in jobs)
              ListTile(
                key: Key('cancel-worker-${job.id}'),
                leading: const Icon(Icons.cancel_outlined),
                title: Text(job.name),
                subtitle: Text(
                  _cancellingWorkers.contains(job.id)
                      ? 'Requesting cancellation…'
                      : 'Cancel request',
                ),
                enabled: !_cancellingWorkers.contains(job.id),
                onTap: () => Navigator.pop(ctx, job),
              ),
            Align(
              alignment: Alignment.centerRight,
              child: TextButton(
                onPressed: () => Navigator.pop(ctx),
                child: const Text('Keep working'),
              ),
            ),
          ],
        ),
      ),
    );
    if (!mounted ||
        job == null ||
        !_activeWorkers.containsKey(job.id) ||
        _cancellingWorkers.contains(job.id)) {
      return;
    }
    setState(() => _cancellingWorkers.add(job.id));
    try {
      await _api.cancelWorker(job.id);
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(content: Text('Cancellation requested for ${job.name}')),
      );
      // The server remains authoritative until the worker has actually stopped.
      await _refreshWorkers();
    } catch (_) {
      if (!mounted) return;
      ScaffoldMessenger.of(context).showSnackBar(
        SnackBar(
          content: Text('Could not cancel ${job.name}. Please try again.'),
        ),
      );
      await _refreshWorkers();
    } finally {
      if (mounted) setState(() => _cancellingWorkers.remove(job.id));
    }
  }

  Widget _buildWorkerStatus() {
    const color = Color(0xFFC084FC);
    return Semantics(
      liveRegion: true,
      onLongPress: _showWorkerActions,
      hint: 'Long-press to cancel a request',
      child: Card(
        key: const Key('background-work-status'),
        color: const Color(0xFF281C3B),
        margin: const EdgeInsets.all(12),
        child: InkWell(
          onLongPress: _showWorkerActions,
          borderRadius: BorderRadius.circular(12),
          child: Padding(
            padding: const EdgeInsets.all(12),
            child: Row(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                if (!_workerStatusUnavailable)
                  const SizedBox(
                    width: 20,
                    height: 20,
                    child: CircularProgressIndicator(
                      strokeWidth: 2,
                      color: color,
                    ),
                  )
                else
                  const Icon(Icons.cloud_off, color: color, size: 20),
                const SizedBox(width: 12),
                Expanded(
                  child: ConstrainedBox(
                    constraints: const BoxConstraints(maxHeight: 150),
                    child: SingleChildScrollView(
                      child: Column(
                        crossAxisAlignment: CrossAxisAlignment.start,
                        children: [
                          Text(
                            _workerStatusUnavailable
                                ? 'PC work status unavailable — reconnecting…'
                                : 'PC agent working (${_activeWorkers.length})',
                            style: const TextStyle(
                              color: color,
                              fontWeight: FontWeight.w600,
                            ),
                          ),
                          for (final job in _activeWorkers.values) ...[
                            const SizedBox(height: 4),
                            Text(
                              '${job.name} • ${_elapsedWorkTime(job.startedAt)} elapsed',
                              maxLines: 2,
                              overflow: TextOverflow.ellipsis,
                            ),
                            if (job.progress.isNotEmpty)
                              Text(
                                'Last update: ${job.progress}',
                                maxLines: 2,
                                overflow: TextOverflow.ellipsis,
                                style: const TextStyle(color: Colors.white70),
                              ),
                          ],
                          const SizedBox(height: 4),
                          Text(
                            _workerStatusUnavailable
                                ? 'Last known tasks shown; current activity is unconfirmed.'
                                : 'You can keep talking. I’ll notify you when the result is ready. Long-press to cancel a request.',
                            style: const TextStyle(
                              fontSize: 12,
                              color: Colors.white70,
                            ),
                          ),
                        ],
                      ),
                    ),
                  ),
                ),
              ],
            ),
          ),
        ),
      ),
    );
  }

  String _elapsedWorkTime(DateTime startedAt) {
    final seconds = DateTime.now()
        .difference(startedAt)
        .inSeconds
        .clamp(0, 999999);
    return seconds < 60 ? '${seconds}s' : '${seconds ~/ 60}m ${seconds % 60}s';
  }

  Widget _buildSimpleVoiceTab() {
    final isActive = _sessionActive;
    final isCapturing = _mode == 'capturing' || _mode == 'reply_window';
    final isPlaying = _mode == 'playing';
    final isWorking = _activeWorkers.isNotEmpty;

    final Color ringColor = isWorking
        ? const Color(0xFFC084FC)
        : !isActive
        ? const Color(0xFF38BDF8)
        : isPlaying
        ? const Color(0xFFFBBF24)
        : isCapturing
        ? const Color(0xFF34D399)
        : const Color(0xFF38BDF8);
    final Color fillColor = isWorking
        ? const Color(0xFF281C3B)
        : !isActive
        ? const Color(0xFF13202E)
        : isPlaying
        ? const Color(0xFF2D2512)
        : isCapturing
        ? const Color(0xFF0E2F24)
        : const Color(0xFF102A3D);

    final IconData centerIcon = !isActive
        ? Icons.mic_none_rounded
        : isPlaying
        ? Icons.graphic_eq_rounded
        : Icons.mic_rounded;

    return Center(
      child: SingleChildScrollView(
        padding: const EdgeInsets.symmetric(horizontal: 24, vertical: 20),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            Text(
              _simpleStatusLabel(),
              textAlign: TextAlign.center,
              style: Theme.of(context).textTheme.titleMedium?.copyWith(
                fontWeight: FontWeight.w600,
                color: isActive ? ringColor : Colors.white70,
              ),
            ),
            const SizedBox(height: 6),
            Text(
              _health == null
                  ? 'Connecting…'
                  : _health!.ok
                  ? (_wsConnected ? 'Connected' : 'Server ready')
                  : 'Server offline',
              style: Theme.of(
                context,
              ).textTheme.bodySmall?.copyWith(color: Colors.white54),
            ),
            if (_microphoneInput case final input?) ...[
              const SizedBox(height: 6),
              Text(input, key: const Key('active-microphone')),
            ],
            const SizedBox(height: 36),
            AnimatedContainer(
              duration: const Duration(milliseconds: 240),
              curve: Curves.easeOutCubic,
              width: 204,
              height: 204,
              decoration: BoxDecoration(
                shape: BoxShape.circle,
                color: fillColor,
                border: Border.all(
                  color: ringColor.withValues(alpha: isActive ? 0.95 : 0.45),
                  width: isActive ? 3.5 : 2.5,
                ),
                boxShadow: [
                  BoxShadow(
                    color: ringColor.withValues(alpha: isActive ? 0.34 : 0.12),
                    blurRadius: isActive ? 34 : 18,
                    spreadRadius: isActive ? 4 : 0,
                  ),
                ],
              ),
              child: Material(
                color: Colors.transparent,
                shape: const CircleBorder(),
                clipBehavior: Clip.antiAlias,
                child: InkWell(
                  key: const Key('simple-main-circle-button'),
                  customBorder: const CircleBorder(),
                  onTap: () async {
                    if (_sessionActive) {
                      await widget.bridge.stopSession();
                    } else {
                      final hasMic = await widget.bridge.requestPermissions();
                      if (!hasMic) {
                        if (mounted) {
                          ScaffoldMessenger.of(context).showSnackBar(
                            const SnackBar(
                              content: Text(
                                'Microphone permission is required for voice capture.',
                              ),
                            ),
                          );
                        }
                        return;
                      }
                      await widget.bridge.startSession(_api.baseUrl);
                    }
                  },
                  child: Column(
                    mainAxisAlignment: MainAxisAlignment.center,
                    children: [
                      Icon(centerIcon, size: 58, color: ringColor),
                      const SizedBox(height: 10),
                      Text(
                        isActive ? 'Active' : 'Start',
                        style: TextStyle(
                          fontSize: 22,
                          fontWeight: FontWeight.w700,
                          color: isActive
                              ? Colors.white
                              : const Color(0xFFE5EEF6),
                        ),
                      ),
                      if (isActive) ...[
                        const SizedBox(height: 3),
                        const Text(
                          'Tap to turn off',
                          style: TextStyle(fontSize: 12, color: Colors.white60),
                        ),
                      ],
                    ],
                  ),
                ),
              ),
            ),
            const SizedBox(height: 28),
            Wrap(
              spacing: 12,
              runSpacing: 10,
              alignment: WrapAlignment.center,
              children: [
                if (isCapturing) ...[
                  FilledButton.icon(
                    onPressed: () => widget.bridge.stopCapture(send: true),
                    icon: const Icon(Icons.send),
                    label: const Text('Send Now'),
                  ),
                  OutlinedButton.icon(
                    onPressed: () => widget.bridge.stopCapture(send: false),
                    icon: const Icon(Icons.close),
                    label: const Text('Cancel'),
                  ),
                ] else if (isPlaying) ...[
                  FilledButton.icon(
                    style: FilledButton.styleFrom(
                      backgroundColor: Colors.redAccent,
                      foregroundColor: Colors.white,
                    ),
                    onPressed: () => widget.bridge.stopPlayback(),
                    icon: const Icon(Icons.stop),
                    label: const Text('Stop Speaking'),
                  ),
                ] else if (isActive) ...[
                  FilledButton.tonalIcon(
                    onPressed: () => widget.bridge.startCapture(),
                    icon: const Icon(Icons.mic),
                    label: const Text('Tap to Speak'),
                  ),
                ],
              ],
            ),
            if (_partial.isNotEmpty || _lastReply.isNotEmpty) ...[
              const SizedBox(height: 26),
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(14),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      if (_partial.isNotEmpty)
                        Text(
                          _partial,
                          style: const TextStyle(
                            color: Colors.white70,
                            fontSize: 13,
                          ),
                        ),
                      if (_partial.isNotEmpty && _lastReply.isNotEmpty)
                        const SizedBox(height: 8),
                      if (_lastReply.isNotEmpty)
                        Text(
                          _lastReply,
                          style: const TextStyle(
                            color: Colors.white,
                            fontSize: 14,
                          ),
                        ),
                    ],
                  ),
                ),
              ),
            ],
            if (_inbox.isNotEmpty && _activeWorkerName.isEmpty) ...[
              const SizedBox(height: 16),
              Card(
                child: ListTile(
                  dense: true,
                  leading: const Icon(
                    Icons.mark_email_unread_outlined,
                    color: Color(0xFF38BDF8),
                  ),
                  title: const Text('Waiting in Inbox'),
                  subtitle: Text(
                    _inbox.first.headline,
                    maxLines: 1,
                    overflow: TextOverflow.ellipsis,
                  ),
                  trailing: isPlaying
                      ? FilledButton.icon(
                          style: FilledButton.styleFrom(
                            backgroundColor: Colors.redAccent,
                            foregroundColor: Colors.white,
                          ),
                          onPressed: () => widget.bridge.stopPlayback(),
                          icon: const Icon(Icons.stop, size: 18),
                          label: const Text('Stop'),
                        )
                      : FilledButton.tonalIcon(
                          onPressed: () {
                            final item = _inbox.first;
                            widget.bridge.playInboxAudio(
                              item.id.toString(),
                              item.audioUrl,
                              item.headline,
                            );
                          },
                          icon: const Icon(Icons.play_arrow, size: 18),
                          label: const Text('Play'),
                        ),
                ),
              ),
            ],
          ],
        ),
      ),
    );
  }

  List<Widget> _buildVoiceOptionsControls() => [
    SwitchListTile(
      dense: true,
      contentPadding: EdgeInsets.zero,
      title: const Text('Hands-free auto-listen'),
      subtitle: const Text(
        'Starts listening when armed and after each reply — no Capture tap needed',
      ),
      value: _handsFreeLoop,
      onChanged: (val) async {
        setState(() => _handsFreeLoop = val);
        final prefs = await SharedPreferences.getInstance();
        await prefs.setBool('hands_free_loop', val);
        await _pushCaptureOptions();
      },
    ),
    SwitchListTile(
      dense: true,
      contentPadding: EdgeInsets.zero,
      title: Text('Auto-send on silence (${_silenceAutoSendSec}s)'),
      subtitle: const Text(
        'Sends automatically after a pause; turn off for Think mode with "send it"',
      ),
      value: _autoSendOnSilence,
      onChanged: (val) async {
        setState(() => _autoSendOnSilence = val);
        final prefs = await SharedPreferences.getInstance();
        await prefs.setBool('auto_send_on_silence', val);
        await _pushCaptureOptions();
      },
    ),
    if (_autoSendOnSilence)
      Slider(
        key: const Key('silence-timeout-slider'),
        min: 2,
        max: 20,
        divisions: 18,
        label: '${_silenceAutoSendSec}s',
        value: _silenceAutoSendSec.toDouble(),
        onChanged: (v) => setState(() => _silenceAutoSendSec = v.round()),
        onChangeEnd: (v) async {
          final secs = v.round();
          final prefs = await SharedPreferences.getInstance();
          await prefs.setInt('silence_auto_send_sec', secs);
          await _pushCaptureOptions();
        },
      ),
    SwitchListTile(
      dense: true,
      contentPadding: EdgeInsets.zero,
      title: const Text('Announce on speaker'),
      subtitle: const Text('Speak inbox knocks even without earbuds'),
      value: _allowSpeakerKnocks,
      onChanged: (val) async {
        setState(() => _allowSpeakerKnocks = val);
        final prefs = await SharedPreferences.getInstance();
        await prefs.setBool('allow_speaker_knocks', val);
        await _pushCaptureOptions();
      },
    ),
  ];

  Widget _buildCockpitTab() {
    final h = _health;
    return ListView(
      padding: const EdgeInsets.all(16),
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(16),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Wrap(
                  spacing: 8,
                  runSpacing: 8,
                  children: [
                    _pill(
                      'Mode: $_mode',
                      _sessionActive ? Colors.lightBlueAccent : Colors.grey,
                    ),
                    _pill(
                      _wsConnected ? 'WS Live' : 'WS Offline',
                      _wsConnected ? Colors.greenAccent : Colors.orangeAccent,
                    ),
                    _pill(
                      _headsetConnected ? 'Headset On' : 'No Headset',
                      _headsetConnected ? Colors.tealAccent : Colors.grey,
                    ),
                    if (_microphoneInput case final input?)
                      _pill(input, Colors.tealAccent),
                    if (_lastRttMs != null)
                      _pill('RTT ${_lastRttMs}ms', Colors.cyanAccent),
                    if (_outboxCount > 0)
                      _pill('Outbox: $_outboxCount', Colors.amberAccent),
                  ],
                ),
                const SizedBox(height: 14),
                Text(
                  h == null
                      ? 'Checking server...'
                      : h.ok
                      ? 'Server ready • STT: ${h.sttEngine} • TTS: ${h.ttsEngine} • Router: ${h.routerProvider}'
                      : 'Server unreachable: ${h.error}',
                  style: Theme.of(context).textTheme.bodySmall,
                ),
                const SizedBox(height: 16),
                SizedBox(
                  width: double.infinity,
                  height: 56,
                  child: FilledButton.icon(
                    onPressed: () async {
                      if (_sessionActive) {
                        await widget.bridge.stopSession();
                      } else {
                        final hasMic = await widget.bridge.requestPermissions();
                        if (!hasMic) {
                          if (mounted) {
                            ScaffoldMessenger.of(context).showSnackBar(
                              const SnackBar(
                                content: Text(
                                  'Microphone permission is required for voice capture.',
                                ),
                              ),
                            );
                          }
                          return;
                        }
                        await widget.bridge.startSession(_api.baseUrl);
                      }
                    },
                    icon: Icon(
                      _sessionActive
                          ? Icons.power_settings_new
                          : Icons.headset_mic,
                    ),
                    label: Text(
                      _sessionActive
                          ? 'Stop 30-Min Session'
                          : 'Arm Voice Session',
                    ),
                  ),
                ),
                const SizedBox(height: 12),
                Row(
                  children: [
                    Expanded(
                      child: ElevatedButton.icon(
                        onPressed: () => _mode == 'capturing'
                            ? widget.bridge.stopCapture(send: true)
                            : widget.bridge.startCapture(),
                        icon: Icon(
                          _mode == 'capturing' ? Icons.send : Icons.mic,
                        ),
                        label: Text(
                          _mode == 'capturing' ? 'Send It' : 'Capture',
                        ),
                      ),
                    ),
                    const SizedBox(width: 8),
                    Expanded(
                      child: OutlinedButton.icon(
                        onPressed: () => widget.bridge.stopCapture(send: false),
                        icon: const Icon(Icons.close),
                        label: const Text('Cancel'),
                      ),
                    ),
                    const SizedBox(width: 8),
                    IconButton.filledTonal(
                      onPressed: () => widget.bridge.stopPlayback(),
                      icon: const Icon(Icons.stop),
                      tooltip: 'Instant Stop',
                    ),
                  ],
                ),
                const SizedBox(height: 8),
                ..._buildVoiceOptionsControls(),
              ],
            ),
          ),
        ),
        const SizedBox(height: 12),
        if (_activeWorkerName.isNotEmpty || _inbox.isNotEmpty)
          Card(
            child: ListTile(
              dense: true,
              leading: Icon(
                _activeWorkerName.isNotEmpty
                    ? Icons.hourglass_top
                    : Icons.mark_email_unread_outlined,
              ),
              title: Text(
                _activeWorkerName.isNotEmpty
                    ? 'Running: $_activeWorkerName'
                    : 'Latest inbox: ${_inbox.first.headline}',
              ),
              subtitle: _activeWorkerName.isEmpty
                  ? Text(_inbox.first.taskName)
                  : null,
              trailing: _activeWorkerName.isEmpty
                  ? (_mode == 'playing'
                        ? FilledButton.icon(
                            style: FilledButton.styleFrom(
                              backgroundColor: Colors.redAccent,
                              foregroundColor: Colors.white,
                            ),
                            onPressed: () => widget.bridge.stopPlayback(),
                            icon: const Icon(Icons.stop, size: 18),
                            label: const Text('Stop'),
                          )
                        : FilledButton.tonalIcon(
                            onPressed: () {
                              final item = _inbox.first;
                              widget.bridge.playInboxAudio(
                                item.id.toString(),
                                item.audioUrl,
                                item.headline,
                              );
                            },
                            icon: const Icon(Icons.play_arrow, size: 18),
                            label: const Text('Play'),
                          ))
                  : null,
            ),
          ),
        if (_statusNotice.isNotEmpty)
          Card(
            child: ListTile(
              dense: true,
              leading: const Icon(Icons.info_outline),
              title: Text(_statusNotice),
            ),
          ),
        if (_partial.isNotEmpty || _lastReply.isNotEmpty)
          Card(
            child: Padding(
              padding: const EdgeInsets.all(14),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  if (_partial.isNotEmpty) ...[
                    const Text(
                      'Live Transcript',
                      style: TextStyle(fontWeight: FontWeight.bold),
                    ),
                    const SizedBox(height: 4),
                    Text(_partial),
                    const SizedBox(height: 10),
                  ],
                  if (_lastReply.isNotEmpty) ...[
                    const Text(
                      'Last Spoken Reply',
                      style: TextStyle(fontWeight: FontWeight.bold),
                    ),
                    const SizedBox(height: 4),
                    Text(_lastReply),
                  ],
                ],
              ),
            ),
          ),
        const SizedBox(height: 12),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text(
                  'Quick Command (Text Debug)',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 8),
                Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: _cmdCtrl,
                        decoration: const InputDecoration(
                          hintText: 'e.g. What is the server status?',
                          border: OutlineInputBorder(),
                          isDense: true,
                        ),
                        onSubmitted: (val) {
                          widget.bridge.sendTextCommand(val);
                          _cmdCtrl.clear();
                        },
                      ),
                    ),
                    const SizedBox(width: 8),
                    IconButton.filled(
                      onPressed: () {
                        widget.bridge.sendTextCommand(_cmdCtrl.text);
                        _cmdCtrl.clear();
                      },
                      icon: const Icon(Icons.arrow_upward),
                    ),
                  ],
                ),
                const SizedBox(height: 12),
                const Text(
                  'Test 4 Cockpit Sound Cues',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 8),
                Wrap(
                  spacing: 8,
                  runSpacing: 8,
                  children: [
                    OutlinedButton(
                      onPressed: () => widget.bridge.playCue('rising_chime'),
                      child: const Text('Rising Chime'),
                    ),
                    OutlinedButton(
                      onPressed: () => widget.bridge.playCue('inbox_knock'),
                      child: const Text('Inbox Knock'),
                    ),
                    OutlinedButton(
                      onPressed: () => widget.bridge.playCue('soft_tick'),
                      child: const Text('Soft Tick'),
                    ),
                    OutlinedButton(
                      onPressed: () =>
                          widget.bridge.playCue('offline_double_beep'),
                      child: const Text('Offline Beep'),
                    ),
                  ],
                ),
              ],
            ),
          ),
        ),
      ],
    );
  }

  Widget _buildInboxTab() {
    if (_inbox.isEmpty) {
      return RefreshIndicator(
        onRefresh: _refreshFlightsAndInbox,
        child: ListView(
          physics: const AlwaysScrollableScrollPhysics(),
          padding: const EdgeInsets.all(24),
          children: const [
            SizedBox(height: 120),
            Center(child: Text('Inbox is clear — no pending briefings.')),
          ],
        ),
      );
    }
    return RefreshIndicator(
      onRefresh: _refreshFlightsAndInbox,
      child: ListView.builder(
        physics: const AlwaysScrollableScrollPhysics(),
        padding: const EdgeInsets.all(16),
        itemCount: _inbox.length,
        itemBuilder: (ctx, i) {
          final item = _inbox[i];
          final isPlaying =
              _mode == 'playing' && _playingItemId == item.id.toString();
          return Card(
            margin: const EdgeInsets.only(bottom: 12),
            child: ExpansionTile(
              title: Text(
                item.headline,
                style: const TextStyle(fontWeight: FontWeight.w600),
              ),
              subtitle: Text(
                '${item.taskName} • ${item.status} • ${item.priority}',
              ),
              children: [
                Padding(
                  padding: const EdgeInsets.fromLTRB(16, 0, 16, 12),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(item.briefingText),
                      const SizedBox(height: 10),
                      Wrap(
                        spacing: 8,
                        children: [
                          FilledButton.tonalIcon(
                            style: FilledButton.styleFrom(
                              backgroundColor: isPlaying ? null : Colors.green,
                              foregroundColor: isPlaying ? null : Colors.white,
                            ),
                            onPressed: () => widget.bridge.playInboxAudio(
                              item.id.toString(),
                              item.audioUrl,
                              item.headline,
                            ),
                            icon: const Icon(Icons.play_arrow),
                            label: const Text('Play'),
                          ),
                          FilledButton.icon(
                            style: FilledButton.styleFrom(
                              backgroundColor: isPlaying
                                  ? Colors.redAccent
                                  : null,
                              foregroundColor: isPlaying ? Colors.white : null,
                            ),
                            onPressed: () => widget.bridge.stopPlayback(),
                            icon: const Icon(Icons.stop),
                            label: const Text('Stop'),
                          ),
                          OutlinedButton.icon(
                            onPressed: () => widget.bridge.seekPlayback(-30),
                            icon: const Icon(Icons.replay_30),
                            label: const Text('-30s'),
                          ),
                          OutlinedButton.icon(
                            onPressed: () => widget.bridge.playNextInbox(),
                            icon: const Icon(Icons.skip_next),
                            label: const Text('Next'),
                          ),
                          TextButton.icon(
                            onPressed: () async {
                              try {
                                await _api.archiveInbox(item.id);
                                await _refreshFlightsAndInbox();
                              } catch (err) {
                                if (mounted) {
                                  ScaffoldMessenger.of(context).showSnackBar(
                                    SnackBar(
                                      content: Text(
                                        'Could not archive item: $err',
                                      ),
                                    ),
                                  );
                                }
                              }
                            },
                            icon: const Icon(Icons.archive_outlined),
                            label: const Text('Archive'),
                          ),
                        ],
                      ),
                    ],
                  ),
                ),
              ],
            ),
          );
        },
      ),
    );
  }

  Widget _buildDiagnosticsTab() {
    return ListView(
      padding: const EdgeInsets.all(16),
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text(
                  'Phase 0 Hardware Spike Suite',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 10),
                Wrap(
                  spacing: 8,
                  runSpacing: 8,
                  children: [
                    ElevatedButton(
                      onPressed: () async {
                        final rep = await widget.bridge.runAudioRouteSpike();
                        setState(() => _spikeReport = rep.toString());
                      },
                      child: const Text('Check microphone route'),
                    ),
                    ElevatedButton(
                      onPressed: () => widget.bridge.runVpnPingProbe(),
                      child: const Text('Test #2: 1s VPN Ping'),
                    ),
                    ElevatedButton(
                      onPressed: () => widget.bridge.runAudioFocusSpike(),
                      child: const Text('Test #3: Audio Focus'),
                    ),
                  ],
                ),
                if (_spikeReport.isNotEmpty) ...[
                  const SizedBox(height: 10),
                  SelectableText(
                    _spikeReport,
                    style: const TextStyle(
                      fontFamily: 'monospace',
                      fontSize: 12,
                    ),
                  ),
                ],
                if (_eventLog.isNotEmpty) ...[
                  const SizedBox(height: 10),
                  const Text(
                    'Media Button / Focus Log',
                    style: TextStyle(fontWeight: FontWeight.bold),
                  ),
                  for (final line in _eventLog.take(6))
                    Text(
                      line,
                      style: const TextStyle(
                        fontFamily: 'monospace',
                        fontSize: 12,
                      ),
                    ),
                ],
              ],
            ),
          ),
        ),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text(
                  'Voice Flight Recorder (Last 24h)',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 8),
                if (_flights.isEmpty)
                  const Text('No recorded turns yet.')
                else
                  for (final r in _flights.take(20))
                    ListTile(
                      dense: true,
                      contentPadding: EdgeInsets.zero,
                      title: Text(
                        r.transcript.isEmpty ? '(empty)' : r.transcript,
                      ),
                      subtitle: Text(
                        '${r.lane} • stt=${r.sttMs.round()}ms router=${r.routerMs.round()}ms '
                        'tts=${r.ttsFirstMs.round()}ms total=${r.totalMs.round()}ms',
                      ),
                    ),
              ],
            ),
          ),
        ),
      ],
    );
  }

  Widget _buildDeeperAiSettingsCard() {
    final config = _deeperAiConfig;
    final choices = <({String key, String modelId, String effort, String label})>[
      for (final option in config?.modelOptions ?? <DeeperAiModelOption>[])
        for (final effort
            in option.backend.isEmpty
                ? config!.reasoningEfforts
                : [option.effort])
          (
            key: '${option.id}|$effort',
            modelId: option.id,
            effort: effort,
            label: option.backend.isEmpty
                ? '${option.label} · ${effort == 'xhigh' ? 'XHigh' : effort} effort'
                : option.label,
          ),
    ];
    final selectedKey = '$_deeperModelId|$_deeperReasoningEffort';
    final hasSelection = choices.any((choice) => choice.key == selectedKey);

    return Card(
      child: Padding(
        padding: const EdgeInsets.all(14),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text(
              'Deeper AI',
              style: TextStyle(fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 4),
            const Text('Choose the configuration for new detailed answers.'),
            const SizedBox(height: 12),
            Row(
              children: [
                Expanded(
                  child: InputDecorator(
                    decoration: const InputDecoration(
                      labelText: 'AI configuration',
                      border: OutlineInputBorder(),
                      contentPadding: EdgeInsets.symmetric(
                        horizontal: 12,
                        vertical: 6,
                      ),
                    ),
                    child: DropdownButtonHideUnderline(
                      child: DropdownButton<String>(
                        key: const Key('deeper-ai-combo'),
                        value: hasSelection ? selectedKey : null,
                        isExpanded: true,
                        itemHeight: null,
                        menuMaxHeight: 360,
                        hint: Text(
                          config == null
                              ? 'Configurations unavailable'
                              : 'Choose a configuration',
                        ),
                        selectedItemBuilder: (context) => [
                          for (final choice in choices)
                            Align(
                              alignment: AlignmentDirectional.centerStart,
                              child: Text(
                                choice.label,
                                maxLines: 2,
                                overflow: TextOverflow.ellipsis,
                              ),
                            ),
                        ],
                        items: [
                          for (final choice in choices)
                            DropdownMenuItem<String>(
                              value: choice.key,
                              child: Padding(
                                padding: const EdgeInsets.symmetric(
                                  vertical: 10,
                                ),
                                child: Text(choice.label),
                              ),
                            ),
                        ],
                        onChanged:
                            config == null ||
                                _savingDeeperAi ||
                                _refreshingDeeperAi
                            ? null
                            : (key) {
                                if (key == null || key == selectedKey) return;
                                final choice = choices.firstWhere(
                                  (choice) => choice.key == key,
                                );
                                unawaited(
                                  _saveDeeperAiSettings(
                                    modelId: choice.modelId,
                                    reasoningEffort: choice.effort,
                                  ),
                                );
                              },
                      ),
                    ),
                  ),
                ),
                IconButton(
                  key: const Key('deeper-ai-refresh'),
                  tooltip: 'Refresh model choices',
                  onPressed: _refreshingDeeperAi || _savingDeeperAi
                      ? null
                      : _refreshDeeperAiChoices,
                  icon: _refreshingDeeperAi
                      ? const SizedBox(
                          width: 18,
                          height: 18,
                          child: CircularProgressIndicator(strokeWidth: 2),
                        )
                      : const Icon(Icons.refresh_rounded, size: 20),
                ),
              ],
            ),
            if (_savingDeeperAi)
              const LinearProgressIndicator(key: Key('deeper-ai-saving')),
          ],
        ),
      ),
    );
  }

  void _showUserGuideSheet() {
    showModalBottomSheet<void>(
      context: context,
      isScrollControlled: true,
      useSafeArea: true,
      showDragHandle: true,
      builder: (ctx) => DraggableScrollableSheet(
        expand: false,
        initialChildSize: 0.78,
        minChildSize: 0.45,
        maxChildSize: 0.94,
        builder: (_, scrollCtrl) => ListView(
          controller: scrollCtrl,
          padding: const EdgeInsets.fromLTRB(20, 4, 20, 28),
          children: const [
            Text(
              'Quick User Guide',
              style: TextStyle(fontSize: 20, fontWeight: FontWeight.bold),
            ),
            SizedBox(height: 6),
            Text('Simple plain-English cheat sheet for eyes-free use.'),
            SizedBox(height: 16),
            Text(
              '1. Getting Started',
              style: TextStyle(fontSize: 15, fontWeight: FontWeight.bold),
            ),
            SizedBox(height: 4),
            Text(
              '• Tap "Arm Voice Session" once.\n'
              '• With Hands-free auto-listen ON, just start talking — no Capture tap needed.\n'
              '• Pause for 10 seconds (adjustable slider) or say "send it" to send.\n'
              '• Tapping Stop or Cancel pauses auto-listening until you tap Capture or your earbud.',
            ),
            SizedBox(height: 14),
            Text(
              '2. Key Phrases',
              style: TextStyle(fontSize: 15, fontWeight: FontWeight.bold),
            ),
            SizedBox(height: 4),
            Text(
              '• "send it" — finish and send right away\n'
              '• "delete it" — discard this recording and start a fresh one\n'
              '• "cancel it" / "never mind" — throw away what you just said\n'
              '• "stop" / "pause" — stop talking right now\n'
              '• "next" / "skip" — jump to the next inbox item\n'
              '• "archive" — clear the current inbox item\n'
              '• "rewind 30 seconds" — go back in playback\n'
              '• "what\'s waiting?" — hear a quick inbox summary',
            ),
            SizedBox(height: 14),
            Text(
              '3. Fast Built-In Commands',
              style: TextStyle(fontSize: 15, fontWeight: FontWeight.bold),
            ),
            SizedBox(height: 4),
            Text(
              '• "Email myself the last report" — sends via Project Manager Proton SMTP (always asks Yes/No first!)\n'
              '• "What repos am I working on?" — lists most active/dirty repos\n'
              '• "Git status" / "Recent commits" — checks repo changes\n'
              '• "Server status" / "Disk and GPU" — quick health check\n'
              '• "Running services" / "Worker status" / "AGY quota"\n'
              '• "Mail status" — verifies Proton SMTP is ready',
            ),
            SizedBox(height: 14),
            Text(
              '4. The 4 Sound Cues',
              style: TextStyle(fontSize: 15, fontWeight: FontWeight.bold),
            ),
            SizedBox(height: 4),
            Text(
              '• Rising chime — heard you and sent it (or confirmed)\n'
              '• Soft knock — a background job finished and is waiting\n'
              '• Soft tick — still holding the line while you think\n'
              '• Low double-beep — offline, error, or needs a Yes/No answer',
            ),
            SizedBox(height: 14),
            Text(
              '5. Teach It (No Retraining)',
              style: TextStyle(fontSize: 15, fontWeight: FontWeight.bold),
            ),
            SizedBox(height: 4),
            Text(
              '• "No, next time always..." — saves a plain-English rule immediately\n'
              '• "Add word <name>" — adds a project or contact name for better speech recognition',
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildSettingsTab() {
    return ListView(
      padding: const EdgeInsets.all(16),
      children: [
        if (_hasNewerApk)
          Card(
            color: const Color(0xFF0E2F24),
            margin: const EdgeInsets.only(bottom: 12),
            child: ListTile(
              leading: const Icon(
                Icons.system_update,
                color: Color(0xFF34D399),
              ),
              title: const Text(
                'APK Update Available',
                style: TextStyle(fontWeight: FontWeight.bold),
              ),
              subtitle: Text(
                'New build ${_manifest!.buildId} ready to install',
              ),
              trailing: FilledButton(
                onPressed: _openUpdatePage,
                child: const Text('Update'),
              ),
            ),
          ),
        Card(
          child: Padding(
            padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 6),
            child: SwitchListTile(
              key: const Key('developer-mode-switch'),
              contentPadding: EdgeInsets.zero,
              title: const Text(
                'Developer Mode',
                style: TextStyle(fontWeight: FontWeight.bold),
              ),
              subtitle: const Text(
                'Show technical Cockpit controls, sound cues, diagnostics, and flight recorder',
              ),
              value: _developerMode,
              onChanged: (val) async {
                setState(() {
                  _developerMode = val;
                  _tab = val ? 3 : 2;
                });
                final prefs = await SharedPreferences.getInstance();
                await prefs.setBool('developer_mode', val);
              },
            ),
          ),
        ),
        const SizedBox(height: 12),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text(
                  'Voice Defaults',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 4),
                ..._buildVoiceOptionsControls(),
              ],
            ),
          ),
        ),
        const SizedBox(height: 12),
        _buildDeeperAiSettingsCard(),
        const SizedBox(height: 12),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Row(
                  children: [
                    const Expanded(
                      child: Text(
                        'Server & OTA Update',
                        style: TextStyle(fontWeight: FontWeight.bold),
                      ),
                    ),
                    IconButton(
                      key: const Key('settings-guide-button'),
                      icon: const Icon(Icons.help_outline),
                      tooltip: 'Quick User Guide',
                      onPressed: _showUserGuideSheet,
                    ),
                  ],
                ),
                const SizedBox(height: 4),
                TextField(
                  controller: _urlCtrl,
                  decoration: const InputDecoration(
                    labelText: 'Server URL (VPN)',
                    border: OutlineInputBorder(),
                    isDense: true,
                  ),
                ),
                const SizedBox(height: 8),
                Text('Installed build: $kBuildId'),
                if (_manifest?.available == true)
                  Text(
                    'Server APK: ${_manifest!.buildId}${_hasNewerApk ? ' (update available!)' : ' (up to date)'}',
                  ),
                const SizedBox(height: 8),
                Wrap(
                  spacing: 8,
                  children: [
                    FilledButton(
                      onPressed: _saveSettings,
                      child: const Text('Save'),
                    ),
                    OutlinedButton.icon(
                      onPressed: _openUpdatePage,
                      icon: const Icon(Icons.system_update),
                      label: const Text('Open /update'),
                    ),
                  ],
                ),
                const SizedBox(height: 6),
                ListTile(
                  dense: true,
                  contentPadding: EdgeInsets.zero,
                  leading: const Icon(Icons.menu_book_outlined),
                  title: const Text('Quick User Guide'),
                  subtitle: const Text(
                    'Key phrases, fast commands, and sound cues in plain English',
                  ),
                  trailing: const Icon(Icons.chevron_right),
                  onTap: _showUserGuideSheet,
                ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 12),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text(
                  '5 Local Reflex Phrases (Hard Cap)',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 4),
                const Text(
                  'Saved for offline/future local matching; live sessions use server streaming STT.',
                  style: TextStyle(fontSize: 12, color: Colors.white70),
                ),
                const SizedBox(height: 8),
                for (final entry in _phraseCtrls.entries)
                  Padding(
                    padding: const EdgeInsets.only(bottom: 8),
                    child: TextField(
                      controller: entry.value,
                      decoration: InputDecoration(
                        labelText: entry.key,
                        border: const OutlineInputBorder(),
                        isDense: true,
                      ),
                    ),
                  ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 12),
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text(
                  'Correction Log (vocab.txt + rules.md)',
                  style: TextStyle(fontWeight: FontWeight.bold),
                ),
                const SizedBox(height: 8),
                TextField(
                  controller: _vocabCtrl,
                  minLines: 3,
                  maxLines: 6,
                  decoration: const InputDecoration(
                    labelText: 'STT Hotword Vocabulary (one per line)',
                    border: OutlineInputBorder(),
                  ),
                ),
                const SizedBox(height: 10),
                TextField(
                  controller: _rulesCtrl,
                  minLines: 4,
                  maxLines: 8,
                  decoration: const InputDecoration(
                    labelText: 'Front-Desk Router Rules (rules.md)',
                    border: OutlineInputBorder(),
                  ),
                ),
                const SizedBox(height: 8),
                FilledButton.tonal(
                  onPressed: () async {
                    try {
                      await _api.saveVocabText(_vocabCtrl.text);
                      await _api.saveRulesMarkdown(_rulesCtrl.text);
                      if (mounted) {
                        ScaffoldMessenger.of(context).showSnackBar(
                          const SnackBar(
                            content: Text(
                              'Updated vocab.txt and rules.md on server',
                            ),
                          ),
                        );
                      }
                    } catch (err) {
                      if (mounted) {
                        ScaffoldMessenger.of(context).showSnackBar(
                          SnackBar(
                            content: Text(
                              'Could not update correction log: $err',
                            ),
                          ),
                        );
                      }
                    }
                  },
                  child: const Text('Push Correction Log'),
                ),
              ],
            ),
          ),
        ),
      ],
    );
  }

  Widget _pill(String label, Color color) => Container(
    padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 5),
    decoration: BoxDecoration(
      color: color.withValues(alpha: 0.14),
      borderRadius: BorderRadius.circular(999),
      border: Border.all(color: color.withValues(alpha: 0.5)),
    ),
    child: Text(
      label,
      style: TextStyle(fontSize: 12, color: color, fontWeight: FontWeight.w600),
    ),
  );
}
