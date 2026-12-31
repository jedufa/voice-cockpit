package org.voicecockpit.app

import android.media.AudioFormat
import android.media.AudioRecord
import android.media.audiofx.AcousticEchoCanceler
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString.Companion.toByteString
import org.json.JSONObject
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/** Streams mic audio only for the lifetime of one spoken playback. */
internal class PlaybackControls(
    client: OkHttpClient,
    serverUrl: String,
    private val route: MicrophoneRoute,
    private val onEvent: (String, MicrophoneInput?) -> Unit,
) : WebSocketListener() {
    private val finished = AtomicBoolean(false)
    private val lock = Any()
    private var recorder: AudioRecord? = null
    private val socket = client.newBuilder()
        .pingInterval(5, TimeUnit.SECONDS)
        .build()
        .newWebSocket(Request.Builder().url("$serverUrl/ws/playback-controls").build(), this)

    override fun onMessage(webSocket: WebSocket, text: String) {
        if (finished.get()) return
        when (JSONObject(text).optString("type")) {
            "ready" -> Thread({ record(webSocket) }, "playback-controls").start()
            "stop" -> finish("playback_voice_stop")
            "unavailable" -> finish("playback_mic_unavailable")
        }
    }

    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) =
        finish("playback_mic_unavailable")

    override fun onClosing(webSocket: WebSocket, code: Int, reason: String) =
        finish("playback_mic_unavailable")

    fun close() {
        finish()
        socket.cancel()
    }

    private fun finish(event: String? = null) {
        if (!finished.compareAndSet(false, true)) return
        synchronized(lock) {
            recorder?.let { runCatching { it.stop() } }
        }
        event?.let { onEvent(it, null) }
    }

    @Suppress("MissingPermission") // The service checks RECORD_AUDIO before opening this connection.
    private fun record(webSocket: WebSocket) {
        var echoCanceler: AcousticEchoCanceler? = null
        var input: AudioRecord? = null
        try {
            val sampleRate = 16_000
            val frame = ByteArray(3_200) // 100 ms of mono PCM16.
            synchronized(lock) {
                if (finished.get()) return
                val minimum = AudioRecord.getMinBufferSize(
                    sampleRate, AudioFormat.CHANNEL_IN_MONO, AudioFormat.ENCODING_PCM_16BIT,
                )
                val audio = AudioRecord(
                    route.source(duringPlayback = true),
                    sampleRate, AudioFormat.CHANNEL_IN_MONO, AudioFormat.ENCODING_PCM_16BIT,
                    maxOf(minimum, frame.size) * 2,
                )
                input = audio
                recorder = audio
                route.configure(audio)
                echoCanceler = runCatching { AcousticEchoCanceler.create(audio.audioSessionId) }.getOrNull()
                runCatching { echoCanceler?.setEnabled(true) }
                audio.startRecording()
                check(audio.recordingState == AudioRecord.RECORDSTATE_RECORDING)
            }
            val audio = checkNotNull(input)
            var reportedInput: MicrophoneInput? = null
            while (!finished.get()) {
                val count = audio.read(frame, 0, frame.size)
                if (finished.get()) break
                // Drop out if the connection falls behind; stale audio should never stop playback.
                if (count < 0 || webSocket.queueSize() > frame.size * 5L) {
                    finish("playback_mic_unavailable")
                    break
                }
                if (count == 0) continue
                val actualInput = MicrophoneInput.current(audio)
                if (route.waitingForBluetooth(actualInput)) continue
                if (!webSocket.send(frame.toByteString(0, count))) {
                    finish("playback_mic_unavailable")
                    break
                }
                if (actualInput != reportedInput) {
                    reportedInput = actualInput
                    onEvent("playback_mic_listening", actualInput)
                }
            }
        } catch (_: Exception) {
            finish("playback_mic_unavailable")
        } finally {
            synchronized(lock) {
                recorder = null
                echoCanceler?.release()
                input?.release()
            }
            webSocket.cancel()
        }
    }
}
