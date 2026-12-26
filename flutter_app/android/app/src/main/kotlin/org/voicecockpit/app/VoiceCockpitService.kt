package org.voicecockpit.app

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.media.AudioAttributes
import android.media.AudioFormat
import android.media.AudioRecord
import android.media.AudioTrack
import android.media.MediaRecorder
import android.os.Binder
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.PowerManager
import android.support.v4.media.MediaMetadataCompat
import android.support.v4.media.session.MediaSessionCompat
import android.support.v4.media.session.PlaybackStateCompat
import android.view.KeyEvent
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import androidx.media.session.MediaButtonReceiver
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

enum class CockpitMode(val wireName: String) {
    IDLE("idle"),
    ARMED_LISTENING("armed_listening"),
    CAPTURING("capturing"),
    PLAYING_BRIEFING("playing"),
    REPLY_WINDOW_4S("reply_window"),
    SHUTDOWN_PROMPT("shutdown_prompt"),
}

/**
 * Core Android Foreground Service ("Ears, Mouth, and Reflexes").
 * Owns MediaSession, AudioFocus, 30-min rolling timer, 90-120s long-pause prompt,
 * 4-second inbox reply window, streaming WebSocket PCM I/O, and offline outbox.
 */
class VoiceCockpitService : Service() {
    companion object {
        const val CHANNEL_ID = "voice_cockpit_session"
        const val NOTIF_ID = 8820
        const val ACTION_TOGGLE_CAPTURE = "org.voicecockpit.app.TOGGLE_CAPTURE"
        const val ACTION_STOP_PLAYBACK = "org.voicecockpit.app.STOP_PLAYBACK"
        const val ACTION_STOP_SESSION = "org.voicecockpit.app.STOP_SESSION"
        private const val CAPTURE_SAMPLE_RATE = 16000
        private const val SESSION_WINDOW_MS = 30 * 60 * 1000L
        private const val SOFT_TICK_INTERVAL_MS = 30_000L
        private const val LONG_PAUSE_PROMPT_MS = 100_000L
        private const val REPLY_WINDOW_MS = 4_000L
    }

    inner class LocalBinder : Binder() {
        fun getService(): VoiceCockpitService = this@VoiceCockpitService
    }

    private val binder = LocalBinder()
    private val mainHandler = Handler(Looper.getMainLooper())
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(3, TimeUnit.SECONDS)
        .readTimeout(20, TimeUnit.SECONDS)
        .build()

    private lateinit var focusHelper: AudioFocusHelper
    private lateinit var outbox: OfflineOutbox
    private lateinit var socket: VoiceSocketClient
    private lateinit var mediaSession: MediaSessionCompat
    private var wakeLock: PowerManager.WakeLock? = null
    val reflexEngine = LocalReflexEngine()

    private var eventListener: ((Map<String, Any?>) -> Unit)? = null
    private var serverUrl: String = "http://localhost:8820"
    private var sessionActive: Boolean = false
    private var mode: CockpitMode = CockpitMode.IDLE
    private var sessionWindowMs: Long = SESSION_WINDOW_MS
    private var lastInteractionMs: Long = 0L
    private var lastRttMs: Long? = null
    private var lastPartial: String = ""
    private var lastReply: String = ""
    private var currentItemId: String? = null
    private var announcedItemId: String? = null
    private var playbackAudioBytes: ByteArray = ByteArray(0)
    private var playbackSampleRate: Int = 22050
    private var playbackByteOffset: Int = 0
    private val playbackRunning = AtomicBoolean(false)
    private val playbackGen = AtomicInteger(0)
    private val playbackLock = Any()
    @Volatile
    private var streamStoppedByUser = false
    private var activePlaybackTrack: AudioTrack? = null
    private var streamPlaybackTrack: AudioTrack? = null
    private var streamSampleRate: Int = 22050
    private var offlineModeForCapture = false

    private var audioRecord: AudioRecord? = null
    private val recording = AtomicBoolean(false)
    private var activeCaptureId: String = ""
    private var offlineBuffer = ByteArrayOutputStream()
    private var lastVoiceActivityMs = 0L
    private var longPausePrompted = false

    @Volatile
    var autoSendOnSilence: Boolean = true
    @Volatile
    var silenceAutoSendSec: Int = 10
    @Volatile
    var handsFreeLoop: Boolean = true
    @Volatile
    var allowSpeakerKnocks: Boolean = true
    @Volatile
    private var autoListenPausedByUser: Boolean = false
    private var autoListenRunnable: Runnable? = null

    private val mediaLog = mutableListOf<String>()
    private val inboxQueue = mutableListOf<Map<String, Any?>>()
    private var inboxCursor = 0

    private val sessionCheckRunnable = object : Runnable {
        override fun run() {
            if (!sessionActive) return
            val elapsed = System.currentTimeMillis() - lastInteractionMs
            if (mode != CockpitMode.SHUTDOWN_PROMPT && elapsed >= sessionWindowMs) {
                setMode(CockpitMode.SHUTDOWN_PROMPT)
                CockpitCues.play(CockpitCue.SOFT_TICK)
                emitEvent("notice", mapOf("message" to "30 minutes quiet. Silence shuts down; say 'Keep listening' to extend."))
                // Silence means shut down safely after 8s.
                mainHandler.postDelayed({
                    if (mode == CockpitMode.SHUTDOWN_PROMPT) {
                        stopSession()
                    }
                }, 8_000L)
            }
            mainHandler.postDelayed(this, 15_000L)
        }
    }

    private val longPauseRunnable = object : Runnable {
        override fun run() {
            if (!recording.get()) return
            val silentMs = System.currentTimeMillis() - lastVoiceActivityMs
            if (mode == CockpitMode.CAPTURING) {
                if (silentMs >= LONG_PAUSE_PROMPT_MS && !longPausePrompted) {
                    longPausePrompted = true
                    CockpitCues.play(CockpitCue.SOFT_TICK)
                    emitEvent("notice", mapOf("message" to "Still thinking, or should I send that?"))
                } else {
                    CockpitCues.play(CockpitCue.SOFT_TICK)
                }
            }
            mainHandler.postDelayed(this, SOFT_TICK_INTERVAL_MS)
        }
    }

    override fun onCreate() {
        super.onCreate()
        createNotificationChannel()
        focusHelper = AudioFocusHelper(this) { focus ->
            emitEvent("focus", mapOf("event" to focus))
        }
        outbox = OfflineOutbox(this)
        socket = VoiceSocketClient(
            onConnected = {
                emitStateSnapshot("ws_connected")
                pushPhoneState()
                if (outbox.count() > 0) {
                    outbox.drainAsync(serverUrl) { uploaded, remaining ->
                        mainHandler.post {
                            emitEvent("outbox", mapOf("uploaded" to uploaded, "remaining" to remaining))
                            emitStateSnapshot("outbox_drained")
                        }
                    }
                }
                scheduleAutoListen(delayMs = 300L)
            },
            onDisconnected = { reason ->
                emitEvent("ws_disconnected", mapOf("reason" to reason))
                emitStateSnapshot("ws_disconnected")
            },
            onTextFrame = { obj -> handleServerMessage(obj) },
            onBinaryFrame = { bytes -> writeStreamTtsBytes(bytes) },
            onRttMs = { rtt ->
                lastRttMs = rtt
                emitEvent("rtt", mapOf("rttMs" to rtt))
                emitStateSnapshot("rtt")
            },
            onAckTimeout = { reason ->
                emitEvent("watchdog_timeout", mapOf("reason" to reason))
                if (recording.get()) {
                    offlineModeForCapture = true
                }
                CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
                emitStateSnapshot("ack_timeout")
            },
        )
        setupMediaSession()
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "voice_cockpit:session")
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        MediaButtonReceiver.handleIntent(mediaSession, intent)
        when (intent?.action) {
            ACTION_TOGGLE_CAPTURE -> {
                if (recording.get()) stopCapture(send = true) else startCapture()
            }
            ACTION_STOP_PLAYBACK -> stopPlayback()
            ACTION_STOP_SESSION -> stopSession()
        }
        return START_NOT_STICKY
    }

    override fun onBind(intent: Intent?): IBinder = binder

    override fun onDestroy() {
        stopSession()
        mediaSession.release()
        super.onDestroy()
    }

    fun setEventListener(listener: ((Map<String, Any?>) -> Unit)?) {
        eventListener = listener
        if (listener != null) emitStateSnapshot("attach")
    }

    fun setServerUrl(url: String) {
        val clean = url.trim().trimEnd('/')
        if (clean.isEmpty()) return
        serverUrl = clean
        if (sessionActive) {
            socket.disconnect()
            socket.connect(serverUrl)
        }
        emitStateSnapshot("url_changed")
    }

    fun setCaptureOptions(
        autoSend: Boolean,
        silenceSec: Int,
        handsFree: Boolean,
        allowSpeaker: Boolean,
    ) {
        autoSendOnSilence = autoSend
        silenceAutoSendSec = silenceSec.coerceIn(2, 20)
        handsFreeLoop = handsFree
        allowSpeakerKnocks = allowSpeaker
        if (handsFree) {
            autoListenPausedByUser = false
        } else {
            cancelAutoListen()
        }
        pushPhoneState()
        emitStateSnapshot("options_changed")
    }

    private fun cancelAutoListen() {
        autoListenRunnable?.let { mainHandler.removeCallbacks(it) }
        autoListenRunnable = null
    }

    private fun scheduleAutoListen(delayMs: Long) {
        cancelAutoListen()
        if (!handsFreeLoop || !sessionActive || autoListenPausedByUser) return
        val r = Runnable {
            autoListenRunnable = null
            if (
                handsFreeLoop &&
                sessionActive &&
                !autoListenPausedByUser &&
                !recording.get() &&
                mode == CockpitMode.ARMED_LISTENING
            ) {
                startCapture(isReplyWindow = false)
            }
        }
        autoListenRunnable = r
        mainHandler.postDelayed(r, delayMs)
    }

    fun startSession(url: String? = null) {
        if (!url.isNullOrBlank()) serverUrl = url.trim().trimEnd('/')
        sessionActive = true
        autoListenPausedByUser = false
        lastInteractionMs = System.currentTimeMillis()
        sessionWindowMs = SESSION_WINDOW_MS
        promoteForeground()
        acquireWakeLock()
        mediaSession.isActive = true
        setMode(CockpitMode.ARMED_LISTENING)
        socket.connect(serverUrl)
        CockpitCues.play(CockpitCue.RISING_CHIME)
        mainHandler.removeCallbacks(sessionCheckRunnable)
        mainHandler.postDelayed(sessionCheckRunnable, 15_000L)
        emitStateSnapshot("session_started")
    }

    fun stopSession() {
        sessionActive = false
        cancelAutoListen()
        stopCapture(send = false)
        stopPlayback()
        mainHandler.removeCallbacks(sessionCheckRunnable)
        mainHandler.removeCallbacks(longPauseRunnable)
        socket.disconnect()
        focusHelper.abandonFocus()
        mediaSession.isActive = false
        releaseWakeLock()
        setMode(CockpitMode.IDLE)
        stopForeground(STOP_FOREGROUND_REMOVE)
        emitStateSnapshot("session_stopped")
    }

    fun startCapture(isReplyWindow: Boolean = false) {
        if (!sessionActive) {
            startSession()
        }
        cancelAutoListen()
        if (!isReplyWindow) {
            autoListenPausedByUser = false
        }
        val hasMic = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
            PackageManager.PERMISSION_GRANTED
        if (!hasMic) {
            emitEvent("error", mapOf("message" to "Microphone permission required."))
            CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
            return
        }
        // Always stop playback first to avoid BT HFP degradation during briefings.
        stopPlayback()
        if (recording.get()) return

        lastInteractionMs = System.currentTimeMillis()
        longPausePrompted = false
        lastVoiceActivityMs = System.currentTimeMillis()
        activeCaptureId = "cap_${UUID.randomUUID().toString().replace("-", "").take(12)}"
        offlineBuffer = ByteArrayOutputStream()
        offlineModeForCapture = !socket.isConnected

        setMode(if (isReplyWindow) CockpitMode.REPLY_WINDOW_4S else CockpitMode.CAPTURING)
        focusHelper.requestSpeechFocus(duckOthers = false)

        if (!offlineModeForCapture) {
            val sent = socket.sendCaptureStartWith1sWatchdog(activeCaptureId, buildPhoneState())
            if (!sent) offlineModeForCapture = true
        }

        val minBuf = AudioRecord.getMinBufferSize(
            CAPTURE_SAMPLE_RATE,
            AudioFormat.CHANNEL_IN_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
        ).coerceAtLeast(3200)

        val recorder = try {
            AudioRecord(
                MediaRecorder.AudioSource.VOICE_RECOGNITION,
                CAPTURE_SAMPLE_RATE,
                AudioFormat.CHANNEL_IN_MONO,
                AudioFormat.ENCODING_PCM_16BIT,
                minBuf * 2,
            )
        } catch (exc: Exception) {
            emitEvent("error", mapOf("message" to "AudioRecord init failed: ${exc.message}"))
            setMode(CockpitMode.ARMED_LISTENING)
            return
        }

        if (recorder.state != AudioRecord.STATE_INITIALIZED) {
            recorder.release()
            emitEvent("error", mapOf("message" to "AudioRecord not initialized"))
            setMode(CockpitMode.ARMED_LISTENING)
            return
        }

        audioRecord = recorder
        recording.set(true)
        recorder.startRecording()
        mainHandler.removeCallbacks(longPauseRunnable)
        mainHandler.postDelayed(longPauseRunnable, SOFT_TICK_INTERVAL_MS)

        if (isReplyWindow) {
            mainHandler.postDelayed({
                if (mode == CockpitMode.REPLY_WINDOW_4S && recording.get()) {
                    // 4 seconds silence = defer safely.
                    val spoken = (System.currentTimeMillis() - lastVoiceActivityMs) < (REPLY_WINDOW_MS - 400L)
                    if (!spoken) {
                        socket.sendJson(JSONObject().put("type", "announcement_ignored"))
                        stopCapture(send = false)
                    }
                }
            }, REPLY_WINDOW_MS)
        }

        val capId = activeCaptureId
        Thread {
            val buf = ByteArray(3200) // 100ms at 16 kHz mono PCM16
            var heardSpeech = false
            var speechFrames = 0
            try {
                while (recording.get()) {
                    val read = recorder.read(buf, 0, buf.size)
                    if (read > 0) {
                        val chunk = buf.copyOf(read)
                        offlineBuffer.write(chunk)
                        val now = System.currentTimeMillis()
                        if (rmsEnergy(chunk) > 550.0) {
                            speechFrames += 1
                            if (speechFrames >= 3) {
                                heardSpeech = true
                            }
                            lastVoiceActivityMs = now
                            longPausePrompted = false
                        } else {
                            speechFrames = 0
                        }
                        if (!offlineModeForCapture && socket.isConnected) {
                            if (!socket.sendBinary(chunk)) {
                                offlineModeForCapture = true
                            }
                        } else {
                            offlineModeForCapture = true
                        }
                        val silenceLimitMs = silenceAutoSendSec.coerceIn(2, 20) * 1000L
                        if (
                            autoSendOnSilence &&
                            mode == CockpitMode.CAPTURING &&
                            heardSpeech &&
                            (now - lastVoiceActivityMs) >= silenceLimitMs
                        ) {
                            mainHandler.post {
                                if (recording.get()) stopCapture(send = true)
                            }
                            break
                        }
                    }
                }
            } finally {
                try {
                    recorder.stop()
                    recorder.release()
                } catch (_: Exception) {
                }
                audioRecord = null
                mainHandler.post {
                    emitEvent("capture_stream_closed", mapOf("captureId" to capId))
                }
            }
        }.start()
        emitStateSnapshot("capture_started")
    }

    fun stopCapture(send: Boolean) {
        if (!recording.getAndSet(false)) {
            if (mode == CockpitMode.CAPTURING || mode == CockpitMode.REPLY_WINDOW_4S) {
                setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
            }
            return
        }
        mainHandler.removeCallbacks(longPauseRunnable)
        val cid = activeCaptureId
        val pcmBytes = offlineBuffer.toByteArray()
        activeCaptureId = ""

        if (!send) {
            autoListenPausedByUser = true
            cancelAutoListen()
            if (socket.isConnected) {
                socket.sendJson(JSONObject().put("type", "capture_cancel").put("capture_id", cid))
            }
            CockpitCues.play(CockpitCue.SOFT_TICK)
        } else if (offlineModeForCapture || !socket.isConnected) {
            outbox.enqueuePcm16(cid, pcmBytes, CAPTURE_SAMPLE_RATE, buildPhoneState())
            CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
            emitEvent("notice", mapOf("message" to "Offline — clip queued (${outbox.count()} waiting)."))
        } else {
            socket.sendJson(JSONObject().put("type", "capture_end").put("capture_id", cid))
            CockpitCues.play(CockpitCue.RISING_CHIME)
        }

        focusHelper.abandonFocus()
        setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
        emitStateSnapshot(if (send) "capture_sent" else "capture_cancelled")
    }

    private fun closeMicAfterServerFinalize(cue: CockpitCue?) {
        if (!recording.getAndSet(false)) {
            return
        }
        mainHandler.removeCallbacks(longPauseRunnable)
        activeCaptureId = ""
        focusHelper.abandonFocus()
        cue?.let { CockpitCues.play(it) }
        setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
        emitStateSnapshot("server_finalized")
    }

    fun sendTextCommand(text: String) {
        val clean = text.trim()
        if (clean.isEmpty()) return
        if (!sessionActive) startSession()
        lastInteractionMs = System.currentTimeMillis()
        val cid = "txt_${UUID.randomUUID().toString().replace("-", "").take(10)}"
        val payload = JSONObject()
            .put("type", "capture_text")
            .put("capture_id", cid)
            .put("text", clean)
            .put("phone_state", JSONObject(buildPhoneState()))
            .put("stream_tts", true)
        if (!socket.sendJson(payload)) {
            emitEvent("error", mapOf("message" to "Not connected to server yet."))
            CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
        }
    }

    fun playCue(name: String) {
        CockpitCues.fromWireName(name)?.let { CockpitCues.play(it) }
    }

    private fun killAudioTrackImmediately(track: AudioTrack?) {
        if (track == null) return
        try {
            track.pause()
        } catch (_: Exception) {
        }
        try {
            track.flush()
        } catch (_: Exception) {
        }
        try {
            track.stop()
        } catch (_: Exception) {
        }
        try {
            track.release()
        } catch (_: Exception) {
        }
    }

    fun stopPlayback(pauseAutoListen: Boolean = true) {
        if (pauseAutoListen) {
            autoListenPausedByUser = true
            cancelAutoListen()
        }
        playbackGen.incrementAndGet()
        playbackRunning.set(false)
        streamStoppedByUser = true
        val activeToKill: AudioTrack?
        val streamToKill: AudioTrack?
        synchronized(playbackLock) {
            activeToKill = activePlaybackTrack
            activePlaybackTrack = null
            streamToKill = streamPlaybackTrack
            streamPlaybackTrack = null
        }
        killAudioTrackImmediately(activeToKill)
        killAudioTrackImmediately(streamToKill)
        focusHelper.abandonFocus()
        if (mode == CockpitMode.PLAYING_BRIEFING) {
            setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
        }
        updateMediaPlaybackState(PlaybackStateCompat.STATE_STOPPED)
        emitStateSnapshot("playback_stopped")
    }

    fun seekPlayback(deltaSec: Int) {
        if (playbackAudioBytes.isEmpty()) return
        val deltaBytes = deltaSec * playbackSampleRate * 2
        val target = (playbackByteOffset + deltaBytes).coerceIn(0, playbackAudioBytes.size)
        playbackByteOffset = target - (target % 2)
        emitEvent("notice", mapOf("message" to "Seeked ${if (deltaSec >= 0) "+" else ""}${deltaSec}s"))
        updateMediaPlaybackState(PlaybackStateCompat.STATE_PLAYING)
    }

    fun playInboxAudio(itemId: String, audioUrl: String, headline: String) {
        stopCapture(send = false)
        stopPlayback(pauseAutoListen = false)
        streamStoppedByUser = false
        val myGen = playbackGen.incrementAndGet()
        currentItemId = itemId
        setMode(CockpitMode.PLAYING_BRIEFING)
        emitStateSnapshot("inbox_loading")
        updateMediaMetadata(headline)
        val fullUrl = if (audioUrl.startsWith("http")) audioUrl else "$serverUrl$audioUrl"
        Thread {
            try {
                val req = Request.Builder().url(fullUrl).build()
                httpClient.newCall(req).execute().use { resp ->
                    if (playbackGen.get() != myGen) return@use
                    if (!resp.isSuccessful) {
                        mainHandler.post {
                            if (playbackGen.get() == myGen) {
                                emitEvent("error", mapOf("message" to "Audio HTTP ${resp.code}"))
                                setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
                                emitStateSnapshot("playback_error")
                            }
                        }
                        return@use
                    }
                    val wavBytes = resp.body?.bytes() ?: return@use
                    if (playbackGen.get() != myGen) return@use
                    val parsed = parseWavPcm16(wavBytes) ?: return@use
                    if (playbackGen.get() != myGen) return@use
                    playbackSampleRate = parsed.first
                    playbackAudioBytes = parsed.second
                    playbackByteOffset = 0
                    startBytePlaybackLoop(myGen)
                }
            } catch (exc: Exception) {
                mainHandler.post {
                    if (playbackGen.get() == myGen) {
                        emitEvent("error", mapOf("message" to "Playback error: ${exc.message}"))
                        setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
                        emitStateSnapshot("playback_error")
                    }
                }
            }
        }.start()
    }

    private fun startBytePlaybackLoop(myGen: Int) {
        if (playbackGen.get() != myGen) return
        focusHelper.requestSpeechFocus(duckOthers = false)
        val minBuf = AudioTrack.getMinBufferSize(
            playbackSampleRate,
            AudioFormat.CHANNEL_OUT_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
        ).coerceAtLeast(4096)
        val track = AudioTrack.Builder()
            .setAudioAttributes(
                AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_MEDIA)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                    .build()
            )
            .setAudioFormat(
                AudioFormat.Builder()
                    .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                    .setSampleRate(playbackSampleRate)
                    .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
                    .build()
            )
            .setBufferSizeInBytes(minBuf * 2)
            .setTransferMode(AudioTrack.MODE_STREAM)
            .build()
        synchronized(playbackLock) {
            if (playbackGen.get() != myGen) {
                killAudioTrackImmediately(track)
                return
            }
            activePlaybackTrack = track
            playbackRunning.set(true)
            track.play()
        }
        mainHandler.post {
            updateMediaPlaybackState(PlaybackStateCompat.STATE_PLAYING)
            emitStateSnapshot("playback_started")
        }

        Thread {
            try {
                while (playbackRunning.get() && playbackGen.get() == myGen && playbackByteOffset < playbackAudioBytes.size) {
                    val remaining = playbackAudioBytes.size - playbackByteOffset
                    val chunk = remaining.coerceAtMost(2048)
                    val written = synchronized(playbackLock) {
                        if (playbackGen.get() != myGen || activePlaybackTrack !== track) {
                            -1
                        } else {
                            track.write(playbackAudioBytes, playbackByteOffset, chunk, AudioTrack.WRITE_NON_BLOCKING)
                        }
                    }
                    if (written < 0) break
                    if (written == 0) {
                        Thread.sleep(10L)
                        continue
                    }
                    playbackByteOffset += written
                }
            } catch (_: Exception) {
            } finally {
                val shouldClean = synchronized(playbackLock) {
                    if (activePlaybackTrack === track) {
                        activePlaybackTrack = null
                        true
                    } else {
                        false
                    }
                }
                if (shouldClean) {
                    playbackRunning.set(false)
                    killAudioTrackImmediately(track)
                }
                mainHandler.post {
                    if (playbackGen.get() == myGen) {
                        focusHelper.abandonFocus()
                        if (mode == CockpitMode.PLAYING_BRIEFING) {
                            setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
                        }
                        updateMediaPlaybackState(PlaybackStateCompat.STATE_STOPPED)
                        emitStateSnapshot("playback_done")
                        if (!streamStoppedByUser) {
                            scheduleAutoListen(delayMs = 450L)
                        }
                    }
                }
            }
        }.start()
    }

    private fun startStreamTts(sampleRate: Int) {
        if (recording.get()) {
            closeMicAfterServerFinalize(null)
        }
        stopPlayback(pauseAutoListen = false)
        streamStoppedByUser = false
        val myGen = playbackGen.incrementAndGet()
        streamSampleRate = sampleRate
        focusHelper.requestSpeechFocus(duckOthers = false)
        val minBuf = AudioTrack.getMinBufferSize(
            sampleRate,
            AudioFormat.CHANNEL_OUT_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
        ).coerceAtLeast(4096)
        val track = AudioTrack.Builder()
            .setAudioAttributes(
                AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_MEDIA)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SPEECH)
                    .build()
            )
            .setAudioFormat(
                AudioFormat.Builder()
                    .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                    .setSampleRate(sampleRate)
                    .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
                    .build()
            )
            .setBufferSizeInBytes(minBuf * 2)
            .setTransferMode(AudioTrack.MODE_STREAM)
            .build()
        synchronized(playbackLock) {
            if (playbackGen.get() != myGen) {
                killAudioTrackImmediately(track)
                return
            }
            streamPlaybackTrack = track
            track.play()
        }
        setMode(CockpitMode.PLAYING_BRIEFING)
        updateMediaPlaybackState(PlaybackStateCompat.STATE_PLAYING)
        emitStateSnapshot("tts_started")
    }

    private fun writeStreamTtsBytes(bytes: ByteArray) {
        if (streamStoppedByUser) return
        synchronized(playbackLock) {
            val track = streamPlaybackTrack ?: return
            try {
                track.write(bytes, 0, bytes.size)
            } catch (_: Exception) {
            }
        }
    }

    private fun finishStreamTts(openReplyWindowMs: Int = 0) {
        if (streamStoppedByUser) {
            streamStoppedByUser = false
            return
        }
        val myGen = playbackGen.get()
        val track = synchronized(playbackLock) {
            val t = streamPlaybackTrack
            streamPlaybackTrack = null
            t
        }
        if (track != null) {
            Thread {
                try {
                    Thread.sleep(200)
                } catch (_: Exception) {
                }
                killAudioTrackImmediately(track)
                mainHandler.post {
                    if (streamStoppedByUser || playbackGen.get() != myGen) return@post
                    focusHelper.abandonFocus()
                    if (mode == CockpitMode.PLAYING_BRIEFING) {
                        setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
                    }
                    updateMediaPlaybackState(PlaybackStateCompat.STATE_STOPPED)
                    emitStateSnapshot("tts_done")
                    if (openReplyWindowMs > 0 && sessionActive) {
                        startCapture(isReplyWindow = true)
                    } else if (handsFreeLoop && sessionActive && !autoListenPausedByUser && !streamStoppedByUser) {
                        scheduleAutoListen(delayMs = 450L)
                    }
                }
            }.start()
        } else if (openReplyWindowMs > 0 && sessionActive) {
            mainHandler.post {
                if (!streamStoppedByUser && playbackGen.get() == myGen) {
                    startCapture(isReplyWindow = true)
                }
            }
        } else if (handsFreeLoop && sessionActive && !autoListenPausedByUser && !streamStoppedByUser) {
            mainHandler.post { scheduleAutoListen(delayMs = 450L) }
        }
    }

    private fun handleServerMessage(obj: JSONObject) {
        when (obj.optString("type")) {
            "hello" -> {
                emitEvent(
                    "hello",
                    mapOf(
                        "sttReady" to obj.optBoolean("stt_ready"),
                        "ttsReady" to obj.optBoolean("tts_ready"),
                        "pendingInbox" to obj.optInt("pending_inbox", 0),
                    ),
                )
            }
            "stt_partial" -> {
                lastPartial = obj.optString("text")
                emitEvent("partial", mapOf("text" to lastPartial))
            }
            "stt_final" -> {
                lastPartial = obj.optString("text")
                emitEvent("partial", mapOf("text" to lastPartial))
                if (recording.get()) {
                    closeMicAfterServerFinalize(CockpitCue.RISING_CHIME)
                }
            }
            "capture_cancelled" -> {
                closeMicAfterServerFinalize(CockpitCue.SOFT_TICK)
                emitEvent("notice", mapOf("message" to "Capture cancelled"))
            }
            "worker_started" -> {
                emitEvent(
                    "worker_started",
                    mapOf(
                        "jobId" to obj.optString("job_id"),
                        "taskName" to obj.optString("task_name"),
                    ),
                )
            }
            "play_cue" -> playCue(obj.optString("cue"))
            "tts_start" -> {
                lastReply = obj.optString("text")
                startStreamTts(obj.optInt("sample_rate", 22050))
                emitEvent("reply", mapOf("text" to lastReply))
            }
            "tts_end" -> finishStreamTts(openReplyWindowMs = obj.optInt("open_reply_window_ms", 0))
            "client_cmd" -> handleClientCmd(obj)
            "inbox_sync" -> {
                emitEvent("inbox_sync", mapOf("pendingCount" to obj.optInt("pending_count", 0)))
            }
            "inbox_knock" -> {
                announcedItemId = obj.optString("item_id")
                val headline = obj.optString("headline")
                val audioUrl = obj.optString("audio_url")
                if (focusHelper.isHeadsetConnected() || allowSpeakerKnocks) {
                    CockpitCues.play(CockpitCue.INBOX_KNOCK)
                    emitEvent("inbox_knock", mapOf("itemId" to announcedItemId, "headline" to headline, "audioUrl" to audioUrl))
                }
            }
            "agent_alert" -> {
                CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
                emitEvent("alert", mapOf("taskName" to obj.optString("task_name"), "message" to obj.optString("message")))
            }
            "confirm_prompt" -> {
                CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
                emitEvent(
                    "confirm_prompt",
                    mapOf(
                        "actionId" to obj.optString("action_id"),
                        "promptText" to obj.optString("prompt_text"),
                        "mode" to obj.optString("mode"),
                    ),
                )
            }
            "turn_result" -> {
                lastInteractionMs = System.currentTimeMillis()
                val replyText = obj.optString("spoken_reply")
                emitEvent(
                    "turn_result",
                    mapOf(
                        "transcript" to obj.optString("transcript"),
                        "reply" to replyText,
                        "lane" to obj.optJSONObject("decision")?.optString("lane").orEmpty(),
                        "totalMs" to obj.optJSONObject("latencies")?.optDouble("total_ms", 0.0),
                    ),
                )
                emitStateSnapshot("turn_result")
                if (replyText.isBlank()) {
                    scheduleAutoListen(delayMs = 600L)
                }
            }
        }
    }

    private fun handleClientCmd(obj: JSONObject) {
        when (obj.optString("cmd")) {
            "stop" -> stopPlayback()
            "next" -> playNextInboxItem()
            "seek" -> seekPlayback(obj.optInt("delta_sec", -30))
            "extend_session" -> {
                sessionWindowMs = (sessionWindowMs * 2).coerceAtMost(4 * 60 * 60 * 1000L)
                lastInteractionMs = System.currentTimeMillis()
                setMode(CockpitMode.ARMED_LISTENING)
                CockpitCues.play(CockpitCue.RISING_CHIME)
            }
            "play_item" -> {
                val id = obj.optString("item_id")
                val url = obj.optString("audio_url")
                if (id.isNotEmpty() && url.isNotEmpty()) {
                    playInboxAudio(id, url, obj.optString("briefing_text"))
                }
            }
            "defer_item" -> {
                stopCapture(send = false)
                setMode(CockpitMode.ARMED_LISTENING)
            }
        }
    }

    fun playNextInboxItem() {
        if (inboxQueue.isEmpty()) return
        val item = inboxQueue[inboxCursor % inboxQueue.size]
        inboxCursor = (inboxCursor + 1) % inboxQueue.size
        playInboxAudio(item["id"].toString(), item["audio_url"].toString(), item["headline"].toString())
    }

    fun updateInboxQueue(items: List<Map<String, Any?>>) {
        inboxQueue.clear()
        inboxQueue.addAll(items)
        inboxCursor = 0
    }

    // --- Phase 0 Hardware Validation Spikes ---

    fun runAudioRouteSpike(): Map<String, Any> {
        val before = focusHelper.getAudioRouteReport()
        val hasMic = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
            PackageManager.PERMISSION_GRANTED
        var micOpened = false
        var modeWithMic = before["audioMode"]
        var scoWithMic = before["scoActive"]
        if (hasMic) {
            val minBuf = AudioRecord.getMinBufferSize(
                CAPTURE_SAMPLE_RATE,
                AudioFormat.CHANNEL_IN_MONO,
                AudioFormat.ENCODING_PCM_16BIT,
            ).coerceAtLeast(3200)
            val rec = AudioRecord(
                MediaRecorder.AudioSource.VOICE_RECOGNITION,
                CAPTURE_SAMPLE_RATE,
                AudioFormat.CHANNEL_IN_MONO,
                AudioFormat.ENCODING_PCM_16BIT,
                minBuf,
            )
            try {
                if (rec.state == AudioRecord.STATE_INITIALIZED) {
                    rec.startRecording()
                    micOpened = true
                    Thread.sleep(250)
                    val during = focusHelper.getAudioRouteReport()
                    modeWithMic = during["audioMode"]
                    scoWithMic = during["scoActive"]
                }
            } finally {
                try {
                    rec.stop()
                    rec.release()
                } catch (_: Exception) {
                }
            }
        }
        CockpitCues.play(CockpitCue.RISING_CHIME)
        return mapOf(
            "before" to before,
            "micOpened" to micOpened,
            "audioModeWithMic" to (modeWithMic ?: -1),
            "scoWithMic" to (scoWithMic ?: false),
            "recommendation" to if (before["bleHeadset"] == true) {
                "LE Audio headset detected — verify voice quality during playback."
            } else if (before["btA2dp"] == true) {
                "Classic Bluetooth A2DP detected — keep mic closed during playback and use earbud tap for Stop."
            } else {
                "No Bluetooth headset detected — connect earbuds to run full Test #1."
            },
        )
    }

    fun runVpnPingProbe() {
        socket.sendPingWithWatchdog(1000L)
    }

    fun runAudioFocusSpike() {
        focusHelper.requestSpeechFocus(duckOthers = true)
        CockpitCues.play(CockpitCue.INBOX_KNOCK)
        mainHandler.postDelayed({
            focusHelper.abandonFocus()
            emitEvent("focus", mapOf("event" to "ABANDONED_AFTER_DUCK"))
        }, 1200L)
    }

    fun getDiagnosticsSnapshot(): Map<String, Any?> = mapOf(
        "route" to focusHelper.getAudioRouteReport(),
        "mediaLog" to mediaLog.takeLast(12),
        "outboxCount" to outbox.count(),
        "wsConnected" to socket.isConnected,
        "lastRttMs" to lastRttMs,
        "mode" to mode.wireName,
        "sessionActive" to sessionActive,
    )

    private fun setupMediaSession() {
        mediaSession = MediaSessionCompat(this, "VoiceCockpitSession").apply {
            setCallback(object : MediaSessionCompat.Callback() {
                override fun onPlay() {
                    recordMediaEvent("onPlay")
                    if (mode == CockpitMode.PLAYING_BRIEFING) stopPlayback() else startCapture()
                }

                override fun onPause() {
                    recordMediaEvent("onPause")
                    if (recording.get()) stopCapture(send = true) else stopPlayback()
                }

                override fun onStop() {
                    recordMediaEvent("onStop")
                    stopPlayback()
                }

                override fun onSkipToNext() {
                    recordMediaEvent("onSkipToNext")
                    playNextInboxItem()
                }

                override fun onSkipToPrevious() {
                    recordMediaEvent("onSkipToPrevious")
                    seekPlayback(-30)
                }

                override fun onMediaButtonEvent(mediaButtonEvent: Intent?): Boolean {
                    val ke = @Suppress("DEPRECATION") mediaButtonEvent?.getParcelableExtra<KeyEvent>(Intent.EXTRA_KEY_EVENT)
                    if (ke != null && ke.action == KeyEvent.ACTION_DOWN) {
                        recordMediaEvent("key:${ke.keyCode}")
                    }
                    return super.onMediaButtonEvent(mediaButtonEvent)
                }
            })
        }
        updateMediaPlaybackState(PlaybackStateCompat.STATE_PAUSED)
    }

    private fun recordMediaEvent(label: String) {
        mediaLog.add("${System.currentTimeMillis() % 100000}:$label")
        if (mediaLog.size > 30) mediaLog.removeAt(0)
        emitEvent("media_button", mapOf("event" to label))
    }

    private fun updateMediaMetadata(title: String) {
        mediaSession.setMetadata(
            MediaMetadataCompat.Builder()
                .putString(MediaMetadataCompat.METADATA_KEY_TITLE, title.ifBlank { "Voice Cockpit" })
                .putString(MediaMetadataCompat.METADATA_KEY_ARTIST, "Home Server")
                .build()
        )
    }

    private fun updateMediaPlaybackState(state: Int) {
        mediaSession.setPlaybackState(
            PlaybackStateCompat.Builder()
                .setActions(
                    PlaybackStateCompat.ACTION_PLAY or
                        PlaybackStateCompat.ACTION_PAUSE or
                        PlaybackStateCompat.ACTION_PLAY_PAUSE or
                        PlaybackStateCompat.ACTION_STOP or
                        PlaybackStateCompat.ACTION_SKIP_TO_NEXT or
                        PlaybackStateCompat.ACTION_SKIP_TO_PREVIOUS
                )
                .setState(state, playbackByteOffset.toLong(), 1.0f)
                .build()
        )
    }

    private fun setMode(next: CockpitMode) {
        mode = next
        pushPhoneState()
    }

    private fun buildPhoneState(): Map<String, Any> = mapOf(
        "mode" to mode.wireName,
        "headset_connected" to focusHelper.isHeadsetConnected(),
        "allow_speaker_knocks" to allowSpeakerKnocks,
        "current_item_id" to (currentItemId ?: ""),
        "announced_item_id" to (announcedItemId ?: ""),
        "playback_pos_ms" to if (playbackSampleRate > 0) (playbackByteOffset * 1000L) / (playbackSampleRate * 2) else 0L,
    )

    private fun pushPhoneState() {
        if (!socket.isConnected) return
        socket.sendJson(
            JSONObject()
                .put("type", "state_update")
                .put("phone_state", JSONObject(buildPhoneState()))
        )
    }

    private fun emitStateSnapshot(reason: String) {
        emitEvent(
            "state",
            mapOf(
                "reason" to reason,
                "sessionActive" to sessionActive,
                "mode" to mode.wireName,
                "wsConnected" to socket.isConnected,
                "headsetConnected" to focusHelper.isHeadsetConnected(),
                "outboxCount" to outbox.count(),
                "lastRttMs" to lastRttMs,
                "partial" to lastPartial,
                "reply" to lastReply,
                "serverUrl" to serverUrl,
                "sessionWindowMin" to (sessionWindowMs / 60000L),
                "autoSendOnSilence" to autoSendOnSilence,
                "silenceAutoSendSec" to silenceAutoSendSec,
                "handsFreeLoop" to handsFreeLoop,
                "allowSpeakerKnocks" to allowSpeakerKnocks,
            ),
        )
    }

    private fun emitEvent(type: String, payload: Map<String, Any?>) {
        val full = HashMap<String, Any?>()
        full["type"] = type
        full.putAll(payload)
        mainHandler.post { eventListener?.invoke(full) }
    }

    private fun promoteForeground() {
        val notif = buildNotification()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            val hasMic = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
                PackageManager.PERMISSION_GRANTED
            var fgsType = ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PLAYBACK
            if (hasMic) {
                fgsType = fgsType or ServiceInfo.FOREGROUND_SERVICE_TYPE_MICROPHONE
            }
            startForeground(NOTIF_ID, notif, fgsType)
        } else {
            startForeground(NOTIF_ID, notif)
        }
    }

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            val ch = NotificationChannel(
                CHANNEL_ID,
                "Voice Cockpit Session",
                NotificationManager.IMPORTANCE_LOW,
            ).apply { description = "Active eyes-free voice session" }
            nm.createNotificationChannel(ch)
        }
    }

    private fun buildNotification(): Notification {
        val openIntent = packageManager.getLaunchIntentForPackage(packageName)
        val openPi = PendingIntent.getActivity(
            this, 0, openIntent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val togglePi = PendingIntent.getService(
            this, 1, Intent(this, VoiceCockpitService::class.java).setAction(ACTION_TOGGLE_CAPTURE),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val stopPlayPi = PendingIntent.getService(
            this, 3, Intent(this, VoiceCockpitService::class.java).setAction(ACTION_STOP_PLAYBACK),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val stopPi = PendingIntent.getService(
            this, 2, Intent(this, VoiceCockpitService::class.java).setAction(ACTION_STOP_SESSION),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(applicationInfo.icon)
            .setContentTitle("Voice Cockpit Active")
            .setContentText("Mode: ${mode.wireName} • Tap Capture or use earbud buttons")
            .setContentIntent(openPi)
            .setOngoing(true)
            .addAction(0, "Capture / Send", togglePi)
            .addAction(0, "Stop Audio", stopPlayPi)
            .addAction(0, "Shut down", stopPi)
            .build()
    }

    private fun acquireWakeLock() {
        val wl = wakeLock ?: return
        if (!wl.isHeld) {
            wl.acquire(4 * 60 * 60 * 1000L)
        }
    }

    private fun releaseWakeLock() {
        val wl = wakeLock ?: return
        if (wl.isHeld) wl.release()
    }

    private fun rmsEnergy(pcm16: ByteArray): Double {
        if (pcm16.size < 2) return 0.0
        var sum = 0.0
        val count = pcm16.size / 2
        var i = 0
        while (i + 1 < pcm16.size) {
            val lo = pcm16[i].toInt() and 0xFF
            val hi = pcm16[i + 1].toInt()
            val sample = (hi shl 8) or lo
            sum += sample.toDouble() * sample.toDouble()
            i += 2
        }
        return kotlin.math.sqrt(sum / count)
    }

    private fun parseWavPcm16(wav: ByteArray): Pair<Int, ByteArray>? {
        if (wav.size < 44) return null
        val sr = ((wav[24].toInt() and 0xFF)) or
            ((wav[25].toInt() and 0xFF) shl 8) or
            ((wav[26].toInt() and 0xFF) shl 16) or
            ((wav[27].toInt() and 0xFF) shl 24)
        // Find "data" chunk cleanly.
        var pos = 12
        while (pos + 8 <= wav.size) {
            val id = String(wav, pos, 4, Charsets.US_ASCII)
            val size = ((wav[pos + 4].toInt() and 0xFF)) or
                ((wav[pos + 5].toInt() and 0xFF) shl 8) or
                ((wav[pos + 6].toInt() and 0xFF) shl 16) or
                ((wav[pos + 7].toInt() and 0xFF) shl 24)
            if (id == "data") {
                val start = pos + 8
                val end = (start + size).coerceAtMost(wav.size)
                return Pair(sr.coerceIn(8000, 48000), wav.copyOfRange(start, end))
            }
            pos += 8 + size.coerceAtLeast(0)
        }
        return Pair(sr.coerceIn(8000, 48000), wav.copyOfRange(44, wav.size))
    }
}
