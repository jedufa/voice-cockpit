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

/**
 * Persistent WebSocket client with impatient 1-second ACK watchdog for VPN handoff detection.
 */
class VoiceSocketClient(
    private val onConnected: () -> Unit,
    private val onDisconnected: (String) -> Unit,
    private val onTextFrame: (JSONObject) -> Unit,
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
    private val pendingCaptureAcks = ConcurrentHashMap<String, Runnable>()
    private var pendingPingRunnable: Runnable? = null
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
        openSocket()
        handler.removeCallbacks(pingLoop)
        handler.postDelayed(pingLoop, 2_000L)
    }

    fun disconnect() {
        shouldRun = false
        isConnected = false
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
        ws?.cancel()
        val wsUrl = serverUrl
            .replaceFirst("https://", "wss://")
            .replaceFirst("http://", "ws://") + "/ws/voice"
        val req = Request.Builder().url(wsUrl).build()
        ws = client.newWebSocket(req, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                isConnected = true
                reconnectDelayMs = 800L
                handler.post { onConnected() }
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                try {
                    val obj = JSONObject(text)
                    val type = obj.optString("type")
                    if (type == "pong") {
                        pendingPingRunnable?.let { handler.removeCallbacks(it) }
                        pendingPingRunnable = null
                        val rtt = (System.currentTimeMillis() - pingSentAt).coerceAtLeast(0L)
                        handler.post { onRttMs(rtt) }
                        return
                    }
                    if (type == "capture_ack") {
                        val cid = obj.optString("capture_id")
                        pendingCaptureAcks.remove(cid)?.let { handler.removeCallbacks(it) }
                    }
                    handler.post { onTextFrame(obj) }
                } catch (_: Exception) {
                }
            }

            override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                val arr = bytes.toByteArray()
                onBinaryFrame(arr)
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                isConnected = false
                cancelAllWatchdogs()
                handler.post { onDisconnected(t.message ?: "socket failure") }
                scheduleReconnect()
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                isConnected = false
                cancelAllWatchdogs()
                handler.post { onDisconnected(reason.ifBlank { "closed($code)" }) }
                scheduleReconnect()
            }
        })
    }

    private fun scheduleReconnect() {
        if (!shouldRun) return
        val delay = reconnectDelayMs
        reconnectDelayMs = (reconnectDelayMs * 2).coerceAtMost(8000L)
        handler.postDelayed({ openSocket() }, delay)
    }

    private fun cancelAllWatchdogs() {
        pendingPingRunnable?.let { handler.removeCallbacks(it) }
        pendingPingRunnable = null
        pendingCaptureAcks.values.forEach { handler.removeCallbacks(it) }
        pendingCaptureAcks.clear()
    }
}
