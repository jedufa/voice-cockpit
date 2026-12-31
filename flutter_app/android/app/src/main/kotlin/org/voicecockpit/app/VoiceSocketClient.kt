package org.voicecockpit.app

import android.os.Handler
import android.os.Looper
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.toByteString
import org.json.JSONObject
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * Persistent WebSocket client with impatient 1-second ACK watchdog for VPN handoff detection.
 */
class VoiceSocketClient(
    private val onConnected: () -> Unit,
    private val onDisconnected: (String) -> Unit,
    private val onTextFrame: (JSONObject) -> Unit,
    private val onStreamControl: (JSONObject) -> Boolean = { false },
    private val onBinaryFrame: (ByteArray) -> Unit,
    private val onRttMs: (Long) -> Unit,
    private val onAckTimeout: (String) -> Unit,
) {
    private val handler = Handler(Looper.getMainLooper())
    private val client = OkHttpClient.Builder()
        .connectTimeout(1500, TimeUnit.MILLISECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .build()

    @Volatile
    private var ws: WebSocket? = null
    @Volatile
    private var serverUrl: String = ""
    @Volatile
    private var shouldRun: Boolean = false
    @Volatile
    var isConnected: Boolean = false
        private set

    private var reconnectDelayMs = 800L
    private var reconnectRunnable: Runnable? = null
    private val socketGen = AtomicLong(0L)
    private val pendingCaptureAcks = ConcurrentHashMap<String, Runnable>()
    private var pendingPingRunnable: Runnable? = null
    @Volatile
    private var pingSentAt = 0L

    private val pingLoop = object : Runnable {
        override fun run() {
            if (!shouldRun) return
            if (isConnected) {
                sendPingWithWatchdog()
            }
            handler.postDelayed(this, 10_000L)
        }
    }

    fun connect(baseHttpUrl: String) {
        serverUrl = baseHttpUrl.trimEnd('/')
        shouldRun = true
        reconnectDelayMs = 800L
        reconnectRunnable?.let { handler.removeCallbacks(it) }
        reconnectRunnable = null
        openSocket()
        handler.removeCallbacks(pingLoop)
        handler.postDelayed(pingLoop, 2_000L)
    }

    fun disconnect() {
        shouldRun = false
        isConnected = false
        socketGen.incrementAndGet()
        reconnectRunnable?.let { handler.removeCallbacks(it) }
        reconnectRunnable = null
        cancelAllWatchdogs()
        handler.removeCallbacksAndMessages(null)
        ws?.close(1000, "client stop")
        ws = null
    }

    fun sendJson(obj: JSONObject): Boolean {
        val sock = ws ?: return false
        if (!isConnected) return false
        return try {
            sock.send(obj.toString())
        } catch (_: Exception) {
            false
        }
    }

    fun sendBinary(bytes: ByteArray): Boolean {
        val sock = ws ?: return false
        if (!isConnected) return false
        return try {
            sock.send(bytes.toByteString())
        } catch (_: Exception) {
            false
        }
    }

    fun sendCaptureStartWith1sWatchdog(captureId: String, phoneState: Map<String, Any>): Boolean {
        val payload = JSONObject()
            .put("type", "capture_start")
            .put("capture_id", captureId)
            .put("phone_state", JSONObject(phoneState))
        val sent = sendJson(payload)
        if (!sent) return false
        val timeout = Runnable {
            if (pendingCaptureAcks.remove(captureId) != null) {
                onAckTimeout("capture_ack_timeout:$captureId")
            }
        }
        pendingCaptureAcks[captureId] = timeout
        handler.postDelayed(timeout, 1000L)
        return true
    }

    fun sendPingWithWatchdog(timeoutMs: Long = 1000L) {
        if (!isConnected) {
            onAckTimeout("not_connected")
            return
        }
        pingSentAt = System.currentTimeMillis()
        val ok = sendJson(JSONObject().put("type", "ping").put("ts", pingSentAt))
        if (!ok) {
            onAckTimeout("ping_send_failed")
            return
        }
        pendingPingRunnable?.let { handler.removeCallbacks(it) }
        val r = Runnable {
            pendingPingRunnable = null
            onAckTimeout("ping_timeout_${timeoutMs}ms")
        }
        pendingPingRunnable = r
        handler.postDelayed(r, timeoutMs)
    }

    private fun openSocket() {
        if (!shouldRun || serverUrl.isBlank()) return
        val myGen = socketGen.incrementAndGet()
        ws?.cancel()
        val wsUrl = serverUrl
            .replaceFirst("https://", "wss://")
            .replaceFirst("http://", "ws://") + "/ws/voice"
        val req = Request.Builder().url(wsUrl).build()
        ws = client.newWebSocket(req, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                if (socketGen.get() != myGen) {
                    webSocket.cancel()
                    return
                }
                isConnected = true
                reconnectDelayMs = 800L
                handler.post {
                    if (socketGen.get() == myGen) onConnected()
                }
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                if (socketGen.get() != myGen) return
                try {
                    val obj = JSONObject(text)
                    val type = obj.optString("type")
                    if (type == "pong") {
                        pendingPingRunnable?.let { handler.removeCallbacks(it) }
                        pendingPingRunnable = null
                        val sentTs = obj.optLong("ts", pingSentAt).takeIf { it > 0L } ?: pingSentAt
                        val rtt = (System.currentTimeMillis() - sentTs).coerceAtLeast(0L)
                        handler.post {
                            if (socketGen.get() == myGen) onRttMs(rtt)
                        }
                        return
                    }
                    if (type == "capture_ack") {
                        val cid = obj.optString("capture_id")
                        pendingCaptureAcks.remove(cid)?.let { handler.removeCallbacks(it) }
                    }
                    // Route TTS stream control synchronously on the reader thread so
                    // start/bytes/end remain strictly ordered with binary PCM frames.
                    if (onStreamControl(obj)) {
                        return
                    }
                    handler.post {
                        if (socketGen.get() == myGen) onTextFrame(obj)
                    }
                } catch (_: Exception) {
                }
            }

            override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                if (socketGen.get() != myGen) return
                val arr = bytes.toByteArray()
                onBinaryFrame(arr)
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                if (socketGen.get() != myGen) return
                isConnected = false
                cancelAllWatchdogs()
                handler.post {
                    if (socketGen.get() == myGen) onDisconnected(t.message ?: "socket failure")
                }
                scheduleReconnect(myGen)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                if (socketGen.get() != myGen) return
                isConnected = false
                cancelAllWatchdogs()
                handler.post {
                    if (socketGen.get() == myGen) onDisconnected(reason.ifBlank { "closed($code)" })
                }
                scheduleReconnect(myGen)
            }
        })
    }

    private fun scheduleReconnect(expectedGen: Long) {
        if (!shouldRun || socketGen.get() != expectedGen) return
        val delay = reconnectDelayMs
        reconnectDelayMs = (reconnectDelayMs * 2).coerceAtMost(8000L)
        reconnectRunnable?.let { handler.removeCallbacks(it) }
        val r = Runnable {
            reconnectRunnable = null
            if (shouldRun && socketGen.get() == expectedGen) {
                openSocket()
            }
        }
        reconnectRunnable = r
        handler.postDelayed(r, delay)
    }

    private fun cancelAllWatchdogs() {
        pendingPingRunnable?.let { handler.removeCallbacks(it) }
        pendingPingRunnable = null
        pendingCaptureAcks.values.forEach { handler.removeCallbacks(it) }
        pendingCaptureAcks.clear()
    }
}
