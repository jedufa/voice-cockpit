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
  const CockpitHomeScreen({
    super.key,
    required this.bridge,
    this.apiClient,
  });

  final CockpitBridge bridge;
  final CockpitApiClient? apiClient;

  @override
  State<CockpitHomeScreen> createState() => _CockpitHomeScreenState();
}

class _CockpitHomeScreenState extends State<CockpitHomeScreen> {
  int _tab = 0;
  late CockpitApiClient _api;
  StreamSubscription<Map<String, Object?>>? _sub;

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

  bool _sessionActive = false;
  bool _wsConnected = false;
  bool _headsetConnected = false;
  bool _autoSendOnSilence = true;
  bool _allowSpeakerKnocks = true;
  String _mode = 'idle';
  int _outboxCount = 0;
  int? _lastRttMs;
  String _partial = '';
  String _lastReply = '';
  String _statusNotice = '';
  String _activeWorkerName = '';
  String _spikeReport = '';
  final List<String> _eventLog = [];

  CockpitHealth? _health;
  List<InboxItem> _inbox = const [];
  List<FlightRecord> _flights = const [];
  ApkManifestInfo? _manifest;
  bool _loading = false;

  @override
  void initState() {
    super.initState();
    _api = widget.apiClient ?? CockpitApiClient(baseUrl: kDefaultServerUrl);
    _sub = widget.bridge.events.listen(_handleBridgeEvent);
    unawaited(_initPrefsAndRefresh());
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
    _autoSendOnSilence = prefs.getBool('auto_send_on_silence') ?? true;
    _allowSpeakerKnocks = prefs.getBool('allow_speaker_knocks') ?? true;
    await widget.bridge.setCaptureOptions(
      autoSendOnSilence: _autoSendOnSilence,
      allowSpeakerKnocks: _allowSpeakerKnocks,
    );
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
        _mode = (evt['mode'] ?? 'idle').toString();
        _outboxCount = (evt['outboxCount'] as num?)?.toInt() ?? 0;
        _lastRttMs = (evt['lastRttMs'] as num?)?.toInt();
        final p = (evt['partial'] ?? '').toString();
        if (p.isNotEmpty) _partial = p;
        final r = (evt['reply'] ?? '').toString();
        if (r.isNotEmpty) _lastReply = r;
        if (evt['reason'] == 'ws_connected') shouldRefresh = true;
      } else if (type == 'hello' || type == 'inbox_sync') {
        if (type == 'inbox_sync') _activeWorkerName = '';
        shouldRefresh = true;
      } else if (type == 'worker_started') {
        _activeWorkerName = (evt['taskName'] ?? 'Background task').toString();
        _statusNotice = 'Working: $_activeWorkerName';
      } else if (type == 'partial') {
        _partial = (evt['text'] ?? '').toString();
      } else if (type == 'reply') {
        _lastReply = (evt['text'] ?? '').toString();
      } else if (type == 'notice' || type == 'error') {
        _statusNotice = (evt['message'] ?? '').toString();
      } else if (type == 'turn_result') {
        _lastReply = (evt['reply'] ?? '').toString();
        _statusNotice = 'Lane ${evt['lane']} • ${(evt['totalMs'] as num?)?.round() ?? 0} ms';
        shouldRefresh = true;
      } else if (type == 'inbox_knock') {
        _activeWorkerName = '';
        _statusNotice = 'Inbox knock: ${evt['headline']}';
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
    final health = await _api.checkHealth();
    List<InboxItem> inbox = _inbox;
    List<FlightRecord> flights = _flights;
    ApkManifestInfo? manifest = _manifest;
    if (health.ok) {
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
      _inbox = inbox;
      _flights = flights;
      _manifest = manifest;
      _loading = false;
    });
  }

  Future<void> _refreshFlightsAndInbox() async {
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

  bool get _hasNewerApk {
    final m = _manifest;
    if (m == null || !m.available || m.buildId.isEmpty) return false;
    return m.buildId != kBuildId;
  }

  @override
  void dispose() {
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
    final body = switch (_tab) {
      0 => _buildCockpitTab(),
      1 => _buildInboxTab(),
      2 => _buildDiagnosticsTab(),
      _ => _buildSettingsTab(),
    };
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
      body: SafeArea(child: body),
      bottomNavigationBar: NavigationBar(
        selectedIndex: _tab,
        onDestinationSelected: (idx) {
          setState(() => _tab = idx);
          if (idx == 1 || idx == 2) {
            unawaited(_refreshFlightsAndInbox());
          }
        },
        destinations: [
          const NavigationDestination(icon: Icon(Icons.mic), label: 'Cockpit'),
          NavigationDestination(
            icon: Badge(
              isLabelVisible: _inbox.isNotEmpty,
              label: Text('${_inbox.length}'),
              child: const Icon(Icons.inbox),
            ),
            label: 'Inbox',
          ),
          const NavigationDestination(icon: Icon(Icons.speed), label: 'Diagnostics'),
          NavigationDestination(
            icon: Badge(
              isLabelVisible: _hasNewerApk,
              child: const Icon(Icons.settings),
            ),
            label: 'Settings',
          ),
        ],
      ),
    );
  }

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
                    _pill('Mode: $_mode', _sessionActive ? Colors.lightBlueAccent : Colors.grey),
                    _pill(_wsConnected ? 'WS Live' : 'WS Offline', _wsConnected ? Colors.greenAccent : Colors.orangeAccent),
                    _pill(_headsetConnected ? 'Headset On' : 'No Headset', _headsetConnected ? Colors.tealAccent : Colors.grey),
                    if (_lastRttMs != null) _pill('RTT ${_lastRttMs}ms', Colors.cyanAccent),
                    if (_outboxCount > 0) _pill('Outbox: $_outboxCount', Colors.amberAccent),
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
                        await widget.bridge.requestPermissions();
                        await widget.bridge.startSession(_api.baseUrl);
                      }
                    },
                    icon: Icon(_sessionActive ? Icons.power_settings_new : Icons.headset_mic),
                    label: Text(_sessionActive ? 'Stop 30-Min Session' : 'Arm Voice Session'),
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
                        icon: Icon(_mode == 'capturing' ? Icons.send : Icons.mic),
                        label: Text(_mode == 'capturing' ? 'Send It' : 'Capture'),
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
                SwitchListTile(
                  dense: true,
                  contentPadding: EdgeInsets.zero,
                  title: const Text('Auto-send on silence (2.2s)'),
                  subtitle: const Text('Hands-free send after pause; turn off for Think mode with "send it"'),
                  value: _autoSendOnSilence,
                  onChanged: (val) async {
                    setState(() => _autoSendOnSilence = val);
                    final prefs = await SharedPreferences.getInstance();
                    await prefs.setBool('auto_send_on_silence', val);
                    await widget.bridge.setCaptureOptions(
                      autoSendOnSilence: _autoSendOnSilence,
                      allowSpeakerKnocks: _allowSpeakerKnocks,
                    );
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
                    await widget.bridge.setCaptureOptions(
                      autoSendOnSilence: _autoSendOnSilence,
                      allowSpeakerKnocks: _allowSpeakerKnocks,
                    );
                  },
                ),
              ],
            ),
          ),
        ),
        const SizedBox(height: 12),
        if (_activeWorkerName.isNotEmpty || _inbox.isNotEmpty)
          Card(
            child: ListTile(
              dense: true,
              leading: Icon(_activeWorkerName.isNotEmpty ? Icons.hourglass_top : Icons.mark_email_unread_outlined),
              title: Text(
                _activeWorkerName.isNotEmpty
                    ? 'Running: $_activeWorkerName'
                    : 'Latest inbox: ${_inbox.last.headline}',
              ),
              subtitle: _activeWorkerName.isEmpty ? Text(_inbox.last.taskName) : null,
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
                            final item = _inbox.last;
                            widget.bridge.playInboxAudio(item.id.toString(), item.audioUrl, item.headline);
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
                    const Text('Live Transcript', style: TextStyle(fontWeight: FontWeight.bold)),
                    const SizedBox(height: 4),
                    Text(_partial),
                    const SizedBox(height: 10),
                  ],
                  if (_lastReply.isNotEmpty) ...[
                    const Text('Last Spoken Reply', style: TextStyle(fontWeight: FontWeight.bold)),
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
                const Text('Quick Command (Text Debug)', style: TextStyle(fontWeight: FontWeight.bold)),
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
                const Text('Test 4 Cockpit Sound Cues', style: TextStyle(fontWeight: FontWeight.bold)),
                const SizedBox(height: 8),
                Wrap(
                  spacing: 8,
                  runSpacing: 8,
                  children: [
                    OutlinedButton(onPressed: () => widget.bridge.playCue('rising_chime'), child: const Text('Rising Chime')),
                    OutlinedButton(onPressed: () => widget.bridge.playCue('inbox_knock'), child: const Text('Inbox Knock')),
                    OutlinedButton(onPressed: () => widget.bridge.playCue('soft_tick'), child: const Text('Soft Tick')),
                    OutlinedButton(onPressed: () => widget.bridge.playCue('offline_double_beep'), child: const Text('Offline Beep')),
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
          return Card(
            margin: const EdgeInsets.only(bottom: 12),
            child: ExpansionTile(
              title: Text(item.headline, style: const TextStyle(fontWeight: FontWeight.w600)),
              subtitle: Text('${item.taskName} • ${item.status} • ${item.priority}'),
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
                              backgroundColor: Colors.redAccent,
                              foregroundColor: Colors.white,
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
                              await _api.archiveInbox(item.id);
                              await _refreshFlightsAndInbox();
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
                const Text('Phase 0 Hardware Spike Suite', style: TextStyle(fontWeight: FontWeight.bold)),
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
                      child: const Text('Test #1: BT HFP / LE Audio'),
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
                  SelectableText(_spikeReport, style: const TextStyle(fontFamily: 'monospace', fontSize: 12)),
                ],
                if (_eventLog.isNotEmpty) ...[
                  const SizedBox(height: 10),
                  const Text('Media Button / Focus Log', style: TextStyle(fontWeight: FontWeight.bold)),
                  for (final line in _eventLog.take(6))
                    Text(line, style: const TextStyle(fontFamily: 'monospace', fontSize: 12)),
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
                const Text('Voice Flight Recorder (Last 24h)', style: TextStyle(fontWeight: FontWeight.bold)),
                const SizedBox(height: 8),
                if (_flights.isEmpty)
                  const Text('No recorded turns yet.')
                else
                  for (final r in _flights.take(20))
                    ListTile(
                      dense: true,
                      contentPadding: EdgeInsets.zero,
                      title: Text(r.transcript.isEmpty ? '(empty)' : r.transcript),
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

  Widget _buildSettingsTab() {
    return ListView(
      padding: const EdgeInsets.all(16),
      children: [
        Card(
          child: Padding(
            padding: const EdgeInsets.all(14),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text('Server & OTA Update', style: TextStyle(fontWeight: FontWeight.bold)),
                const SizedBox(height: 8),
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
                  Text('Server APK: ${_manifest!.buildId}${_hasNewerApk ? ' (update available!)' : ' (up to date)'}'),
                const SizedBox(height: 8),
                Wrap(
                  spacing: 8,
                  children: [
                    FilledButton(onPressed: _saveSettings, child: const Text('Save')),
                    OutlinedButton.icon(
                      onPressed: () => launchUrl(
                        Uri.parse('${_api.baseUrl}/update'),
                        mode: LaunchMode.externalApplication,
                      ),
                      icon: const Icon(Icons.system_update),
                      label: const Text('Open /update'),
                    ),
                  ],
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
                const Text('5 Local Reflex Phrases (Hard Cap)', style: TextStyle(fontWeight: FontWeight.bold)),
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
                const Text('Correction Log (vocab.txt + rules.md)', style: TextStyle(fontWeight: FontWeight.bold)),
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
                    await _api.saveVocabText(_vocabCtrl.text);
                    await _api.saveRulesMarkdown(_rulesCtrl.text);
                    if (mounted) {
                      ScaffoldMessenger.of(context).showSnackBar(
                        const SnackBar(content: Text('Updated vocab.txt and rules.md on server')),
                      );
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
    child: Text(label, style: TextStyle(fontSize: 12, color: color, fontWeight: FontWeight.w600)),
  );
}
