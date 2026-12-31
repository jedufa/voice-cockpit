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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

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

    private sealed class TtsStreamItem {
        data class Start(
            val streamId: Long,
            val captureId: String,
            val text: String,
            val sampleRate: Int,
        ) : TtsStreamItem()

        data class Audio(val streamId: Long, val bytes: ByteArray) : TtsStreamItem()

        data class End(
            val streamId: Long,
            val captureId: String,
            val openReplyWindowMs: Int,
        ) : TtsStreamItem()

        data object Poison : TtsStreamItem()
    }

    private var eventListener: ((Map<String, Any?>) -> Unit)? = null
    @Volatile
    private var serverUrl: String = "http://localhost:8820"
    @Volatile
    private var sessionActive: Boolean = false
    @Volatile
    private var foregroundHasMicrophone: Boolean = false
    @Volatile
    private var mode: CockpitMode = CockpitMode.IDLE
    private var sessionWindowMs: Long = SESSION_WINDOW_MS
    private var lastInteractionMs: Long = 0L
    private var lastRttMs: Long? = null
    private var lastPartial: String = ""
    private var lastReply: String = ""
    private var currentItemId: String? = null
    private var currentAudioUrl: String? = null
    private var currentHeadline: String? = null
    private var announcedItemId: String? = null
    private var playbackAudioBytes: ByteArray = ByteArray(0)
    private var playbackSampleRate: Int = 22050
    private var playbackByteOffset: Int = 0
    private val playbackRunning = AtomicBoolean(false)
    private val playbackGen = AtomicInteger(0)
    private val playbackLock = Any()
    private val streamSessionId = AtomicLong(0L)
    private val cancelledStreamId = AtomicLong(0L)
    @Volatile
    private var streamIsOpen = false
    private val ttsStreamQueue = LinkedBlockingQueue<TtsStreamItem>()
    private var ttsStreamThread: Thread? = null
    private var activePlaybackTrack: AudioTrack? = null
    private var streamPlaybackTrack: AudioTrack? = null
    private var streamFramesWritten = 0L
    private var playbackControls: PlaybackControls? = null
    private var playbackMicListening = false
    private var playbackRoute: MicrophoneRoute? = null
    @Volatile private var microphoneInput: MicrophoneInput? = null
    @Volatile private var lastMicrophoneInput: MicrophoneInput? = null
    @Volatile
    private var pendingTurnId: String? = null
    @Volatile
    private var declinedOfferId: String? = null
    @Volatile
    private var captureHasVoice = false

    private fun canOfferInbox(): Boolean =
        sessionActive && !autoListenPausedByUser && pendingTurnId == null &&
            (mode == CockpitMode.ARMED_LISTENING ||
                (mode == CockpitMode.CAPTURING && !captureHasVoice &&
                    System.currentTimeMillis() - lastVoiceActivityMs >= 500L))

    private val inboxCheck = object : Runnable {
        override fun run() {
            if (!sessionActive) return
            if (canOfferInbox() && (allowSpeakerKnocks || focusHelper.isHeadsetConnected())) {
                socket.sendJson(JSONObject().put("type", "inbox_check")
                    .put("phone_state", JSONObject(buildPhoneState())))
            }
            mainHandler.postDelayed(this, 2_000L)
        }
    }
    private var offlineModeForCapture = false

    private var audioRecord: AudioRecord? = null
    private var captureRoute: MicrophoneRoute? = null
    private val recording = AtomicBoolean(false)
    @Volatile
    private var activeCaptureId: String = ""
    private var offlineBuffer = ByteArrayOutputStream()
    @Volatile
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
    @Volatile
    private var shutdownPromptActive: Boolean = false
    private var shutdownRunnable: Runnable? = null

    private val mediaLog = mutableListOf<String>()
    private val inboxQueue = mutableListOf<Map<String, Any?>>()
    private var inboxCursor = 0

    private fun cancelShutdownPrompt() {
        shutdownPromptActive = false
        shutdownRunnable?.let { mainHandler.removeCallbacks(it) }
        shutdownRunnable = null
    }

    private fun scheduleShutdownTimeout(delayMs: Long = 10_000L) {
        shutdownRunnable?.let { mainHandler.removeCallbacks(it) }
        val r = Runnable {
            shutdownRunnable = null
            if (!sessionActive || !shutdownPromptActive) return@Runnable
            if (pendingTurnId != null || (recording.get() && captureHasVoice)) {
                scheduleShutdownTimeout(5_000L)
                return@Runnable
            }
            stopSession()
        }
        shutdownRunnable = r
        mainHandler.postDelayed(r, delayMs)
    }

    private val sessionCheckRunnable = object : Runnable {
        override fun run() {
            if (!sessionActive) return
            val elapsed = System.currentTimeMillis() - lastInteractionMs
            if (!shutdownPromptActive && elapsed >= sessionWindowMs) {
                if (mode != CockpitMode.PLAYING_BRIEFING && !(recording.get() && captureHasVoice)) {
                    shutdownPromptActive = true
                    CockpitCues.play(CockpitCue.SOFT_TICK)
                    emitEvent("notice", mapOf("message" to "30 minutes quiet. Silence shuts down; say 'Keep listening' to extend."))
                    setMode(CockpitMode.SHUTDOWN_PROMPT)
                    if (!recording.get()) {
                        startCapture(isReplyWindow = true, pauseMedia = false)
                    }
                    scheduleShutdownTimeout(10_000L)
                }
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
                drainOutboxIfConnected()
                scheduleAutoListen(delayMs = 300L)
            },
            onDisconnected = { reason ->
                pendingTurnId = null
                declinedOfferId = null
                cancelPendingTtsStreams()
                emitEvent("ws_disconnected", mapOf("reason" to reason))
                emitStateSnapshot("ws_disconnected")
            },
            onTextFrame = { obj -> handleServerMessage(obj) },
            onStreamControl = { obj -> handleStreamControlOnReader(obj) },
            onBinaryFrame = { bytes -> enqueueStreamTtsBytes(bytes) },
            onRttMs = { rtt ->
                lastRttMs = rtt
                drainOutboxIfConnected()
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
        startTtsStreamWriter()
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "voice_cockpit:session")
    }

    private fun drainOutboxIfConnected() {
        if (!socket.isConnected || outbox.count() <= 0) return
        outbox.drainAsync(serverUrl) { uploaded, remaining ->
            mainHandler.post {
                emitEvent("outbox", mapOf("uploaded" to uploaded, "remaining" to remaining))
                emitStateSnapshot("outbox_drained")
            }
        }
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
        ttsStreamQueue.offer(TtsStreamItem.Poison)
        ttsStreamThread?.interrupt()
        ttsStreamThread = null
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

    private fun scheduleAutoListen(delayMs: Long, restartCapture: Boolean = false, isReplyWindow: Boolean = false) {
        cancelAutoListen()
        if ((!handsFreeLoop && !restartCapture) || !sessionActive || autoListenPausedByUser) return
        val r = Runnable {
            autoListenRunnable = null
            if (
                (handsFreeLoop || restartCapture) &&
                sessionActive &&
                !autoListenPausedByUser &&
                !recording.get() &&
                mode == CockpitMode.ARMED_LISTENING
            ) {
                startCapture(isReplyWindow = isReplyWindow, pauseMedia = false)
            }
        }
        autoListenRunnable = r
        mainHandler.postDelayed(r, delayMs)
    }

    fun startSession(url: String? = null) {
        if (!url.isNullOrBlank()) serverUrl = url.trim().trimEnd('/')
        sessionActive = true
        declinedOfferId = null
        cancelShutdownPrompt()
        traceStartedAt = android.os.SystemClock.elapsedRealtime()
        traceCaptureId = ""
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
        mainHandler.removeCallbacks(inboxCheck)
        mainHandler.post(inboxCheck)
        emitStateSnapshot("session_started")
    }

    fun stopSession() {
        sessionActive = false
        pendingTurnId = null
        declinedOfferId = null
        cancelShutdownPrompt()
        mainHandler.removeCallbacks(inboxCheck)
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
        foregroundHasMicrophone = false
        emitStateSnapshot("session_stopped")
    }

    fun startCapture(isReplyWindow: Boolean = false, pauseMedia: Boolean = !isReplyWindow) {
        if (!sessionActive) {
            startSession()
        } else {
            refreshForegroundServiceType()
        }
        cancelAutoListen()
        if (!isReplyWindow) {
            autoListenPausedByUser = false
        }
        val hasMic = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
            PackageManager.PERMISSION_GRANTED
        if (!hasMic) {
            recordPhoneTrace("mic_unavailable")
            emitEvent("error", mapOf("message" to "Microphone permission required."))
            CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
            return
        }
        if (recording.get()) return
        // Release the playback recorder before opening the command microphone.
        stopPlayback(pauseAutoListen = false)

        lastInteractionMs = System.currentTimeMillis()
        longPausePrompted = false
        lastVoiceActivityMs = System.currentTimeMillis()
        captureHasVoice = false
        activeCaptureId = "cap_${UUID.randomUUID().toString().replace("-", "").take(12)}"
        traceCaptureId = activeCaptureId
        offlineBuffer = ByteArrayOutputStream()
        offlineModeForCapture = !socket.isConnected

        setMode(
            when {
                shutdownPromptActive -> CockpitMode.SHUTDOWN_PROMPT
                isReplyWindow -> CockpitMode.REPLY_WINDOW_4S
                else -> CockpitMode.CAPTURING
            }
        )
        val route = focusHelper.openMicrophoneRoute()
        captureRoute = route
        // Automatic listening must leave playback focus with the media app after read-aloud.
        if (pauseMedia) {
            focusHelper.requestSpeechFocus(usage = route.playbackUsage)
        }

        val minBuf = AudioRecord.getMinBufferSize(
            CAPTURE_SAMPLE_RATE,
            AudioFormat.CHANNEL_IN_MONO,
            AudioFormat.ENCODING_PCM_16BIT,
        ).coerceAtLeast(3200)

        var openingRecorder: AudioRecord? = null
        val recorder = try {
            AudioRecord(
                route.source(duringPlayback = false),
                CAPTURE_SAMPLE_RATE,
                AudioFormat.CHANNEL_IN_MONO,
                AudioFormat.ENCODING_PCM_16BIT,
                minBuf * 2,
            ).also { recorder ->
                openingRecorder = recorder
                route.configure(recorder)
                check(recorder.state == AudioRecord.STATE_INITIALIZED)
                recorder.startRecording()
                check(recorder.recordingState == AudioRecord.RECORDSTATE_RECORDING)
            }
        } catch (exc: Exception) {
            runCatching { openingRecorder?.release() }
            closeCaptureMicrophone()
            activeCaptureId = ""
            focusHelper.abandonFocus()
            recordPhoneTrace("mic_start_failed")
            emitEvent("error", mapOf("message" to "Could not start microphone: ${exc.message}"))
            setMode(CockpitMode.ARMED_LISTENING)
            emitStateSnapshot("mic_start_failed")
            return
        }

        audioRecord = recorder
        recording.set(true)
        if (!offlineModeForCapture && !socket.sendCaptureStartWith1sWatchdog(activeCaptureId, buildPhoneState())) {
            offlineModeForCapture = true
        }
        mainHandler.removeCallbacks(longPauseRunnable)
        mainHandler.postDelayed(longPauseRunnable, SOFT_TICK_INTERVAL_MS)

        val capId = activeCaptureId
        val captureBuffer = offlineBuffer

        Thread {
            val buf = ByteArray(3200) // 100ms at 16 kHz mono PCM16
            var heardSpeech = false
            var speechFrames = 0
            var input: MicrophoneInput? = null
            try {
                while (recording.get() && activeCaptureId == capId) {
                    val read = recorder.read(buf, 0, buf.size)
                    if (read < 0) break
                    if (read > 0 && activeCaptureId == capId) {
                        val actualInput = MicrophoneInput.current(recorder)
                        if (route.waitingForBluetooth(actualInput)) continue
                        if (actualInput != input) {
                            val firstFrame = input == null
                            input = actualInput
                            mainHandler.post {
                                if (activeCaptureId == capId && recording.get()) {
                                    reportMicrophoneInput(actualInput)
                                    if (firstFrame && isReplyWindow) startReplyTimeout(capId)
                                }
                            }
                        }
                        val chunk = buf.copyOf(read)
                        captureBuffer.write(chunk)
                        val now = System.currentTimeMillis()
                        if (rmsEnergy(chunk) > 550.0) {
                            speechFrames += 1
                            if (speechFrames >= (if (isReplyWindow) 1 else 3)) {
                                captureHasVoice = true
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
                        val shortSilence = isReplyWindow || mode == CockpitMode.SHUTDOWN_PROMPT
                        val silenceLimitMs = if (shortSilence) 750L else silenceAutoSendSec.coerceIn(2, 20) * 1000L
                        if (
                            (shortSilence || (autoSendOnSilence && mode == CockpitMode.CAPTURING)) &&
                            heardSpeech &&
                            (now - lastVoiceActivityMs) >= silenceLimitMs
                        ) {
                            mainHandler.post {
                                if (recording.get() && activeCaptureId == capId) {
                                    recordPhoneTrace("auto_send")
                                    stopCapture(send = true)
                                }
                            }
                            break
                        }
                    }
                }
            } finally {
                runCatching { recorder.stop() }
                recorder.release()
                mainHandler.post {
                    if (audioRecord === recorder) audioRecord = null
                    if (activeCaptureId == capId && recording.get()) {
                        stopCapture(send = false, pauseAutoListen = false)
                    }
                    emitEvent("capture_stream_closed", mapOf("captureId" to capId))
                }
            }
        }.start()
        emitStateSnapshot("capture_started")
    }

    private fun startReplyTimeout(capId: String) {
        if (shutdownPromptActive) return
        mainHandler.postDelayed({
            if (activeCaptureId == capId && recording.get() && !captureHasVoice && !shutdownPromptActive) {
                recordPhoneTrace("reply_timeout")
                stopCapture(send = false, pauseAutoListen = false)
                scheduleAutoListen(delayMs = 300L)
            }
        }, REPLY_WINDOW_MS)
    }

    private fun closeCaptureMicrophone() {
        audioRecord?.let { runCatching { it.stop() } }
        audioRecord = null
        captureRoute?.close()
        captureRoute = null
        microphoneInput = null
    }

    private fun reportMicrophoneInput(input: MicrophoneInput) {
        microphoneInput = input
        lastMicrophoneInput = input
        emitStateSnapshot("microphone_input")
    }

    fun stopCapture(send: Boolean, pauseAutoListen: Boolean = !send) {
        if (!recording.getAndSet(false)) {
            if (mode == CockpitMode.CAPTURING || mode == CockpitMode.REPLY_WINDOW_4S) {
                setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
            }
            return
        }
        mainHandler.removeCallbacks(longPauseRunnable)
        val cid = activeCaptureId
        val pcmBytes = if (send) offlineBuffer.toByteArray() else null
        activeCaptureId = ""
        closeCaptureMicrophone()

        if (!send) {
            clearDraft()
            if (pauseAutoListen) {
                autoListenPausedByUser = true
                cancelAutoListen()
            }
            if (socket.isConnected) {
                socket.sendJson(JSONObject().put("type", "capture_cancel").put("capture_id", cid))
            }
            CockpitCues.play(CockpitCue.SOFT_TICK)
        } else if (offlineModeForCapture || !socket.isConnected) {
            outbox.enqueuePcm16(cid, checkNotNull(pcmBytes), CAPTURE_SAMPLE_RATE, buildPhoneState())
            CockpitCues.play(CockpitCue.OFFLINE_DOUBLE_BEEP)
            emitEvent("notice", mapOf("message" to "Offline — clip queued (${outbox.count()} waiting)."))
            drainOutboxIfConnected()
        } else {
            if (socket.sendJson(JSONObject().put("type", "capture_end").put("capture_id", cid))) {
                pendingTurnId = cid
            }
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
        closeCaptureMicrophone()
        focusHelper.abandonFocus()
        cue?.let { CockpitCues.play(it) }
        setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
        emitStateSnapshot("server_finalized")
    }

    private fun clearDraft() {
        offlineBuffer = ByteArrayOutputStream()
        lastPartial = ""
        emitEvent("partial", mapOf("text" to ""))
    }

    private fun isCurrentCapture(id: String): Boolean =
        id.isNotEmpty() && (id == activeCaptureId || id == pendingTurnId)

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
        if (socket.sendJson(payload)) {
            pendingTurnId = cid
            traceCaptureId = cid
        } else {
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

    private fun cancelPendingTtsStreams() {
        val current = streamSessionId.get()
        while (true) {
            val prev = cancelledStreamId.get()
            if (prev >= current || cancelledStreamId.compareAndSet(prev, current)) break
        }
        streamIsOpen = false
        ttsStreamQueue.removeIf { item ->
            when (item) {
                is TtsStreamItem.Start -> item.streamId <= current
                is TtsStreamItem.Audio -> item.streamId <= current
                is TtsStreamItem.End -> item.streamId <= current
                TtsStreamItem.Poison -> false
            }
        }
    }

    private fun isStreamCancelled(streamId: Long): Boolean =
        streamId <= cancelledStreamId.get()

    fun stopPlayback(pauseAutoListen: Boolean = true) {
        closePlaybackControls()
        if (pauseAutoListen) {
            autoListenPausedByUser = true
            cancelAutoListen()
        }
        playbackGen.incrementAndGet()
        playbackRunning.set(false)
        cancelPendingTtsStreams()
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
        releasePlaybackRoute()
        focusHelper.abandonFocus()
        if (mode == CockpitMode.PLAYING_BRIEFING) {
            setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
        }
        if (!sessionActive) {
            stopForeground(STOP_FOREGROUND_REMOVE)
            foregroundHasMicrophone = false
        }
        updateMediaPlaybackState(PlaybackStateCompat.STATE_STOPPED)
        emitStateSnapshot("playback_stopped")
    }

    private fun closePlaybackControls() {
        playbackControls?.close()
        playbackControls = null
        playbackMicListening = false
        if (!recording.get()) microphoneInput = null
    }

    private fun releasePlaybackRoute() {
        val route = synchronized(playbackLock) {
            playbackRoute.also { playbackRoute = null }
        }
        route?.close()
    }

    private fun listenDuringPlayback(generation: Int) {
        if (playbackGen.get() != generation) return
        val route = playbackRoute
        if (route == null) {
            recordPhoneTrace("playback_mic_unavailable")
            return
        }
        playbackControls = PlaybackControls(httpClient, serverUrl, route) { event, input ->
            mainHandler.post {
                if (playbackGen.get() != generation || mode != CockpitMode.PLAYING_BRIEFING) return@post
                recordPhoneTrace(event)
                when (event) {
                    "playback_voice_stop" -> stopPlayback()
                    "playback_mic_listening" -> {
                        playbackMicListening = true
                        input?.let(::reportMicrophoneInput)
                    }
                    "playback_mic_unavailable" -> {
                        closePlaybackControls()
                        emitStateSnapshot(event)
                    }
                }
            }
        }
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
        stopCapture(send = false, pauseAutoListen = false)
        stopPlayback(pauseAutoListen = false)
        val myGen = playbackGen.incrementAndGet()
        currentItemId = itemId
        currentAudioUrl = audioUrl
        currentHeadline = headline
        setMode(CockpitMode.PLAYING_BRIEFING)
        if (!sessionActive) promoteForeground()
        emitStateSnapshot("inbox_loading")
        updateMediaMetadata(headline)
        val fullUrl = if (audioUrl.startsWith("http")) audioUrl else "$serverUrl$audioUrl"
        Thread {
            try {
                val req = Request.Builder().url(fullUrl).build()
                httpClient.newCall(req).execute().use { resp ->
                    if (playbackGen.get() != myGen) return@use
                    check(resp.isSuccessful) { "Audio HTTP ${resp.code}" }
                    val wavBytes = resp.body?.bytes() ?: error("No audio returned")
                    if (playbackGen.get() != myGen) return@use
                    val parsed = parseWavPcm16(wavBytes) ?: error("Unsupported audio")
                    mainHandler.post {
                        if (playbackGen.get() != myGen) return@post
                        playbackSampleRate = parsed.first
                        playbackAudioBytes = parsed.second
                        playbackByteOffset = 0
                        try {
                            startBytePlaybackLoop(myGen)
                        } catch (exc: Exception) {
                            handlePlaybackError(exc)
                        }
                    }
                }
            } catch (exc: Exception) {
                mainHandler.post {
                    if (playbackGen.get() == myGen) {
                        handlePlaybackError(exc)
                    }
                }
            }
        }.start()
    }

    private fun handlePlaybackError(exc: Exception) {
        stopPlayback(pauseAutoListen = false)
        emitEvent("error", mapOf("message" to "Playback error: ${exc.message}"))
        emitStateSnapshot("playback_error")
    }

    private fun createPlaybackTrack(sampleRate: Int, expectedGen: Int): AudioTrack? {
        val route = if (ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
            PackageManager.PERMISSION_GRANTED) {
            focusHelper.openMicrophoneRoute()
        } else {
            null
        }
        if (playbackGen.get() != expectedGen) {
            route?.close()
            return null
        }
        val usage = route?.playbackUsage ?: AudioAttributes.USAGE_MEDIA
        focusHelper.requestSpeechFocus(usage = usage)
        val track = try {
            val minBuf = AudioTrack.getMinBufferSize(
                sampleRate,
                AudioFormat.CHANNEL_OUT_MONO,
                AudioFormat.ENCODING_PCM_16BIT,
            ).coerceAtLeast(4096)
            AudioTrack.Builder()
                .setAudioAttributes(
                    AudioAttributes.Builder()
                        .setUsage(usage)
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
        } catch (exc: Exception) {
            route?.close()
            focusHelper.abandonFocus()
            throw exc
        }
        val previousRoute: MicrophoneRoute?
        val stale: Boolean
        synchronized(playbackLock) {
            if (playbackGen.get() != expectedGen) {
                previousRoute = null
                stale = true
            } else {
                previousRoute = playbackRoute
                playbackRoute = route
                stale = false
            }
        }
        previousRoute?.close()
        if (stale) {
            killAudioTrackImmediately(track)
            route?.close()
            focusHelper.abandonFocus()
            return null
        }
        return track
    }

    private fun startBytePlaybackLoop(myGen: Int) {
        if (playbackGen.get() != myGen) return
        val track = createPlaybackTrack(playbackSampleRate, myGen) ?: return
        val cancelled = synchronized(playbackLock) {
            if (playbackGen.get() != myGen) {
                true
            } else {
                activePlaybackTrack = track
                playbackRunning.set(true)
                track.play()
                false
            }
        }
        if (cancelled) {
            killAudioTrackImmediately(track)
            releasePlaybackRoute()
            focusHelper.abandonFocus()
            return
        }
        updateMediaPlaybackState(PlaybackStateCompat.STATE_PLAYING)
        emitStateSnapshot("playback_started")
        listenDuringPlayback(myGen)

        Thread {
            var framesWritten = 0L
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
                    framesWritten += written / 2
                }
                waitForAudioDrain(track, framesWritten) { activePlaybackTrack === track }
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
                        closePlaybackControls()
                        releasePlaybackRoute()
                        focusHelper.abandonFocus()
                        if (mode == CockpitMode.PLAYING_BRIEFING) {
                            setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
                        }
                        if (!sessionActive) {
                            stopForeground(STOP_FOREGROUND_REMOVE)
                            foregroundHasMicrophone = false
                        }
                        updateMediaPlaybackState(PlaybackStateCompat.STATE_STOPPED)
                        emitStateSnapshot("playback_done")
                        scheduleAutoListen(delayMs = 450L)
                    }
                }
            }
        }.start()
    }

    private fun handleStreamControlOnReader(obj: JSONObject): Boolean {
        return when (obj.optString("type")) {
            "inbox_knock" -> {
                val id = obj.optString("item_id")
                if (!canOfferInbox()) {
                    declinedOfferId = id
                    mainHandler.post { recordPhoneTrace("inbox_busy") }
                    true
                } else {
                    false
                }
            }
            "tts_start" -> {
                val captureId = obj.optString("capture_id")
                val declined = declinedOfferId
                if (declined != null && captureId == "knock_$declined") {
                    true
                } else {
                    val sid = streamSessionId.incrementAndGet()
                    streamIsOpen = true
                    ttsStreamQueue.offer(
                        TtsStreamItem.Start(
                            streamId = sid,
                            captureId = captureId,
                            text = obj.optString("text"),
                            sampleRate = obj.optInt("sample_rate", 22050),
                        )
                    )
                    true
                }
            }
            "tts_end" -> {
                val declined = declinedOfferId
                val captureId = obj.optString("capture_id")
                if (declined != null && captureId == "knock_$declined") {
                    declinedOfferId = null
                    socket.sendJson(JSONObject().put("type", "inbox_retry").put("item_id", declined))
                } else if (streamIsOpen) {
                    val sid = streamSessionId.get()
                    streamIsOpen = false
                    ttsStreamQueue.offer(
                        TtsStreamItem.End(
                            streamId = sid,
                            captureId = captureId,
                            openReplyWindowMs = obj.optInt("open_reply_window_ms", 0),
                        )
                    )
                }
                true
            }
            else -> false
        }
    }

    private fun enqueueStreamTtsBytes(bytes: ByteArray) {
        if (!streamIsOpen) return
        val sid = streamSessionId.get()
        if (isStreamCancelled(sid)) return
        ttsStreamQueue.offer(TtsStreamItem.Audio(sid, bytes))
    }

    private fun startTtsStreamWriter() {
        val thread = Thread({
            var activeStreamId = -1L
            var activeGen = -1
            var activeTrack: AudioTrack? = null
            var framesWritten = 0L

            fun closeActiveStream() {
                val track = activeTrack ?: return
                activeTrack = null
                val owned = synchronized(playbackLock) {
                    if (streamPlaybackTrack === track) {
                        streamPlaybackTrack = null
                        true
                    } else {
                        false
                    }
                }
                if (owned) {
                    killAudioTrackImmediately(track)
                }
            }

            try {
                while (!Thread.currentThread().isInterrupted) {
                    val item = ttsStreamQueue.take()
                    when (item) {
                        TtsStreamItem.Poison -> break
                        is TtsStreamItem.Start -> {
                            closeActiveStream()
                            if (isStreamCancelled(item.streamId)) continue
                            if (recording.get()) {
                                val closed = CountDownLatch(1)
                                mainHandler.post {
                                    try {
                                        if (recording.get()) closeMicAfterServerFinalize(null)
                                    } finally {
                                        closed.countDown()
                                    }
                                }
                                runCatching { closed.await(500L, TimeUnit.MILLISECONDS) }
                            }
                            if (isStreamCancelled(item.streamId)) continue
                            val prevActive: AudioTrack?
                            val prevStream: AudioTrack?
                            val myGen = playbackGen.incrementAndGet()
                            playbackRunning.set(false)
                            synchronized(playbackLock) {
                                prevActive = activePlaybackTrack
                                activePlaybackTrack = null
                                prevStream = streamPlaybackTrack
                                streamPlaybackTrack = null
                            }
                            killAudioTrackImmediately(prevActive)
                            killAudioTrackImmediately(prevStream)
                            releasePlaybackRoute()
                            val track = try {
                                createPlaybackTrack(item.sampleRate, myGen)
                            } catch (exc: Exception) {
                                mainHandler.post {
                                    if (playbackGen.get() == myGen) handlePlaybackError(exc)
                                }
                                continue
                            } ?: continue
                            val staleBeforePlay = synchronized(playbackLock) {
                                if (playbackGen.get() != myGen || isStreamCancelled(item.streamId)) {
                                    activeTrack = null
                                    true
                                } else {
                                    streamPlaybackTrack = track
                                    streamFramesWritten = 0L
                                    track.play()
                                    activeTrack = track
                                    activeStreamId = item.streamId
                                    activeGen = myGen
                                    framesWritten = 0L
                                    false
                                }
                            }
                            if (staleBeforePlay) {
                                killAudioTrackImmediately(track)
                                releasePlaybackRoute()
                                focusHelper.abandonFocus()
                                continue
                            }
                            mainHandler.post {
                                if (playbackGen.get() != myGen || isStreamCancelled(item.streamId)) return@post
                                traceCaptureId = item.captureId
                                lastReply = item.text
                                setMode(CockpitMode.PLAYING_BRIEFING)
                                updateMediaPlaybackState(PlaybackStateCompat.STATE_PLAYING)
                                emitStateSnapshot("tts_started")
                                emitEvent("reply", mapOf("text" to lastReply))
                                listenDuringPlayback(myGen)
                            }
                        }
                        is TtsStreamItem.Audio -> {
                            val track = activeTrack ?: continue
                            if (item.streamId != activeStreamId || isStreamCancelled(item.streamId)) continue
                            var offset = 0
                            while (offset < item.bytes.size && !isStreamCancelled(item.streamId) && playbackGen.get() == activeGen) {
                                val written = synchronized(playbackLock) {
                                    if (playbackGen.get() != activeGen || streamPlaybackTrack !== track || isStreamCancelled(item.streamId)) {
                                        -1
                                    } else {
                                        track.write(
                                            item.bytes,
                                            offset,
                                            item.bytes.size - offset,
                                            AudioTrack.WRITE_NON_BLOCKING,
                                        )
                                    }
                                }
                                if (written < 0) break
                                if (written == 0) {
                                    Thread.sleep(10L)
                                    continue
                                }
                                offset += written
                                framesWritten += written / 2
                                synchronized(playbackLock) {
                                    if (streamPlaybackTrack === track) {
                                        streamFramesWritten = framesWritten
                                    }
                                }
                            }
                        }
                        is TtsStreamItem.End -> {
                            if (isStreamCancelled(item.streamId)) {
                                if (item.streamId == activeStreamId) closeActiveStream()
                                continue
                            }
                            val track = if (item.streamId == activeStreamId) activeTrack else null
                            val myGen = if (item.streamId == activeStreamId) activeGen else playbackGen.get()
                            if (track != null) {
                                waitForAudioDrain(track, framesWritten) {
                                    streamPlaybackTrack === track && !isStreamCancelled(item.streamId)
                                }
                                closeActiveStream()
                            }
                            activeStreamId = -1L
                            mainHandler.post {
                                if (isStreamCancelled(item.streamId) || (track != null && playbackGen.get() != myGen)) {
                                    return@post
                                }
                                closePlaybackControls()
                                releasePlaybackRoute()
                                focusHelper.abandonFocus()
                                if (mode == CockpitMode.PLAYING_BRIEFING) {
                                    setMode(if (sessionActive) CockpitMode.ARMED_LISTENING else CockpitMode.IDLE)
                                }
                                updateMediaPlaybackState(PlaybackStateCompat.STATE_STOPPED)
                                emitStateSnapshot("tts_done")
                                if (item.openReplyWindowMs > 0 && sessionActive) {
                                    startCapture(isReplyWindow = true)
                                } else if (handsFreeLoop && sessionActive && !autoListenPausedByUser) {
                                    scheduleAutoListen(delayMs = 450L)
                                }
                            }
                        }
                    }
                }
            } catch (_: InterruptedException) {
            } finally {
                closeActiveStream()
            }
        }, "tts-stream-writer").apply {
            isDaemon = true
            start()
        }
        ttsStreamThread = thread
    }

    private fun waitForAudioDrain(track: AudioTrack, frames: Long, ownsTrack: () -> Boolean) {
        val deadline = android.os.SystemClock.elapsedRealtime() + 2_000L
        while (android.os.SystemClock.elapsedRealtime() < deadline) {
            val drained = synchronized(playbackLock) {
                !ownsTrack() || (track.playbackHeadPosition.toLong() and 0xFFFFFFFFL) >= frames
            }
            if (drained) return
            Thread.sleep(20L)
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
                if (!isCurrentCapture(obj.optString("capture_id"))) return
                lastPartial = obj.optString("text")
                emitEvent("partial", mapOf("text" to lastPartial))
            }
            "stt_final" -> {
                val id = obj.optString("capture_id")
                if (!isCurrentCapture(id)) return
                val captureStillOpen = id == activeCaptureId
                if (captureStillOpen) pendingTurnId = id
                lastPartial = obj.optString("text")
                emitEvent("partial", mapOf("text" to lastPartial))
                if (captureStillOpen) {
                    closeMicAfterServerFinalize(CockpitCue.RISING_CHIME)
                }
            }
            "capture_cancelled" -> {
                val id = obj.optString("capture_id")
                if (!isCurrentCapture(id)) return
                val restart = obj.optBoolean("restart_capture")
                val replyWindow = mode == CockpitMode.REPLY_WINDOW_4S
                if (id == pendingTurnId) pendingTurnId = null
                // A late cancellation for a submitted turn cannot clear a newer recording.
                if (recording.get() && id != activeCaptureId) return
                clearDraft()
                if (id == activeCaptureId) {
                    closeMicAfterServerFinalize(CockpitCue.SOFT_TICK)
                } else {
                    CockpitCues.play(CockpitCue.SOFT_TICK)
                }
                scheduleAutoListen(delayMs = 300L, restartCapture = restart, isReplyWindow = restart && replyWindow)
                emitEvent("notice", mapOf("message" to if (restart) "Recording deleted" else "Capture cancelled"))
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
            "client_cmd" -> handleClientCmd(obj)
            "inbox_sync" -> {
                emitEvent("inbox_sync", mapOf("pendingCount" to obj.optInt("pending_count", 0)))
            }
            "inbox_knock" -> {
                val id = obj.optString("item_id")
                if (!canOfferInbox()) {
                    declinedOfferId = id
                    recordPhoneTrace("inbox_busy")
                    return
                }
                announcedItemId = id
                recordPhoneTrace("inbox_offered")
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
            "confirm_result" -> {
                playCue(obj.optString("cue"))
                emitEvent(
                    "confirm_result",
                    mapOf(
                        "actionId" to obj.optString("action_id"),
                        "status" to obj.optString("status"),
                        "summary" to obj.optString("summary"),
                    ),
                )
            }
            "turn_result" -> {
                if (obj.optString("capture_id") == pendingTurnId) pendingTurnId = null
                lastInteractionMs = System.currentTimeMillis()
                cancelShutdownPrompt()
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

    private fun resumePlayback() {
        if (playbackAudioBytes.isEmpty()) {
            val id = currentItemId
            val url = currentAudioUrl
            if (!id.isNullOrEmpty() && !url.isNullOrEmpty()) {
                playInboxAudio(id, url, currentHeadline.orEmpty())
            }
            return
        }
        stopCapture(send = false, pauseAutoListen = false)
        stopPlayback(pauseAutoListen = false)
        if (playbackByteOffset >= playbackAudioBytes.size) {
            playbackByteOffset = 0
        }
        val myGen = playbackGen.incrementAndGet()
        setMode(CockpitMode.PLAYING_BRIEFING)
        if (!sessionActive) promoteForeground()
        try {
            startBytePlaybackLoop(myGen)
        } catch (exc: Exception) {
            handlePlaybackError(exc)
        }
    }

    private fun repeatPlayback() {
        if (playbackAudioBytes.isNotEmpty()) {
            playbackByteOffset = 0
            resumePlayback()
            return
        }
        val id = currentItemId
        val url = currentAudioUrl
        if (!id.isNullOrEmpty() && !url.isNullOrEmpty()) {
            playInboxAudio(id, url, currentHeadline.orEmpty())
        } else if (inboxQueue.isNotEmpty()) {
            playNextInboxItem()
        }
    }

    private fun handleClientCmd(obj: JSONObject) {
        when (obj.optString("cmd")) {
            "stop" -> stopPlayback()
            "resume" -> resumePlayback()
            "repeat" -> repeatPlayback()
            "next" -> playNextInboxItem()
            "seek" -> seekPlayback(obj.optInt("delta_sec", -30))
            "archive" -> {
                val id = obj.optString("item_id").takeIf { it.isNotEmpty() && it != "null" }
                    ?: currentItemId
                    ?: announcedItemId
                if (!id.isNullOrEmpty()) {
                    inboxQueue.removeAll { it["id"].toString() == id }
                    inboxCursor = if (inboxQueue.isEmpty()) 0 else inboxCursor % inboxQueue.size
                    if (currentItemId == id) {
                        currentItemId = null
                        currentAudioUrl = null
                        currentHeadline = null
                    }
                    if (announcedItemId == id) announcedItemId = null
                }
                emitEvent("inbox_sync", mapOf("archivedItemId" to id))
            }
            "extend_session" -> {
                cancelShutdownPrompt()
                sessionWindowMs = (sessionWindowMs * 2).coerceAtMost(4 * 60 * 60 * 1000L)
                lastInteractionMs = System.currentTimeMillis()
                setMode(CockpitMode.ARMED_LISTENING)
                CockpitCues.play(CockpitCue.RISING_CHIME)
            }
            "play_item" -> {
                val id = obj.optString("item_id")
                val url = obj.optString("audio_url")
                if (id.isNotEmpty() && url.isNotEmpty()) {
                    recordPhoneTrace("inbox_accepted")
                    playInboxAudio(id, url, obj.optString("briefing_text"))
                }
            }
            "defer_item" -> {
                recordPhoneTrace("inbox_deferred")
                announcedItemId = null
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

    fun runAudioRouteSpike(): Map<String, Any> = focusHelper.getAudioRouteReport() + mapOf(
        "activeMicrophone" to (microphoneInput?.label ?: "No active microphone"),
        "lastMicrophone" to (lastMicrophoneInput?.label ?: "Start listening to check the microphone"),
    )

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

    private val phoneTrace = ArrayDeque<JSONObject>()
    private var traceStartedAt = android.os.SystemClock.elapsedRealtime()
    private var traceCaptureId = ""

    private fun recordPhoneTrace(event: String) {
        if (phoneTrace.size == 64) phoneTrace.removeFirst()
        phoneTrace.addLast(
            JSONObject()
                .put("event", event)
                .put("mode", mode.wireName)
                .put("capture_id", traceCaptureId)
                .put("elapsed_ms", android.os.SystemClock.elapsedRealtime() - traceStartedAt)
                .put("rtt_ms", lastRttMs)
                .put("silence_ms", silenceAutoSendSec * 1000)
                .put("sdk", Build.VERSION.SDK_INT)
                .put("headset", focusHelper.isHeadsetConnected())
                .put("hands_free", handsFreeLoop)
                .put("auto_send", autoSendOnSilence)
        )
        if (socket.sendJson(JSONObject().put("type", "phone_trace")
                .put("events", org.json.JSONArray(phoneTrace.toList())))) {
            phoneTrace.clear()
        }
    }

    private fun emitStateSnapshot(reason: String) {
        when (reason) {
            "session_started", "session_stopped", "ws_connected", "ws_disconnected", "ack_timeout",
            "capture_started", "capture_sent", "capture_cancelled", "server_finalized", "turn_result",
            "inbox_loading", "tts_started", "tts_done", "playback_started", "playback_done",
            "playback_error", "playback_stopped" -> recordPhoneTrace(reason)
        }
        emitEvent(
            "state",
            mapOf(
                "reason" to reason,
                "sessionActive" to sessionActive,
                "mode" to mode.wireName,
                "currentItemId" to currentItemId,
                "wsConnected" to socket.isConnected,
                "headsetConnected" to focusHelper.isHeadsetConnected(),
                "playbackMicListening" to playbackMicListening,
                "microphoneInput" to microphoneInput?.label,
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
            foregroundHasMicrophone = hasMic
        } else {
            startForeground(NOTIF_ID, notif)
            foregroundHasMicrophone = true
        }
    }

    fun refreshForegroundServiceType() {
        if (!sessionActive || Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return
        val hasMic = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
            PackageManager.PERMISSION_GRANTED
        if (hasMic && !foregroundHasMicrophone) {
            runCatching { promoteForeground() }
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
