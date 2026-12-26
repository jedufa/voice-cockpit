package org.voicecockpit.app

import android.content.Context
import android.util.Base64
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.io.File
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/** Persists offline voice clips as WAV + metadata JSON and auto-drains on reconnect. */
class OfflineOutbox(context: Context) {
    private val dir = File(context.filesDir, "offline_outbox").apply { mkdirs() }
    private val draining = AtomicBoolean(false)
    private val http = OkHttpClient.Builder()
        .connectTimeout(3, TimeUnit.SECONDS)
        .readTimeout(20, TimeUnit.SECONDS)
        .build()

    fun enqueuePcm16(
        captureId: String,
        pcmBytes: ByteArray,
        sampleRate: Int,
        phoneState: Map<String, Any>,
    ) {
        if (pcmBytes.isEmpty()) return
        val wav = wrapPcm16InWav(pcmBytes, sampleRate)
        val wavFile = File(dir, "$captureId.wav")
        val metaFile = File(dir, "$captureId.json")
        wavFile.writeBytes(wav)
        val meta = JSONObject()
            .put("capture_id", captureId)
            .put("created_at", System.currentTimeMillis())
            .put("phone_state", JSONObject(phoneState))
        metaFile.writeText(meta.toString())
    }

    fun count(): Int = dir.listFiles { _, name -> name.endsWith(".json") }?.size ?: 0

    fun drainAsync(serverBaseUrl: String, onDrained: (Int, Int) -> Unit) {
        if (!draining.compareAndSet(false, true)) return
        Thread {
            var uploaded = 0
            try {
                val base = serverBaseUrl.trimEnd('/')
                val metas = dir.listFiles { _, name -> name.endsWith(".json") }
                    ?.sortedBy { it.name }
                    ?: emptyList()
                for (metaFile in metas) {
                    val captureId = metaFile.nameWithoutExtension
                    val wavFile = File(dir, "$captureId.wav")
                    if (!wavFile.isFile) {
                        metaFile.delete()
                        continue
                    }
                    try {
                        val meta = JSONObject(metaFile.readText())
                        val b64 = Base64.encodeToString(wavFile.readBytes(), Base64.NO_WRAP)
                        val bodyJson = JSONObject()
                            .put("capture_id", captureId)
                            .put("audio_base64", b64)
                            .put("phone_state", meta.optJSONObject("phone_state") ?: JSONObject())
                        val req = Request.Builder()
                            .url("$base/clips/upload")
                            .post(bodyJson.toString().toRequestBody("application/json".toMediaType()))
                            .build()
                        http.newCall(req).execute().use { resp ->
                            if (resp.isSuccessful) {
                                wavFile.delete()
                                metaFile.delete()
                                uploaded += 1
                            } else {
                                break
                            }
                        }
                    } catch (_: Exception) {
                        break
                    }
                }
            } finally {
                draining.set(false)
                onDrained(uploaded, count())
            }
        }.start()
    }

    companion object {
        fun wrapPcm16InWav(pcm: ByteArray, sampleRate: Int): ByteArray {
            val out = ByteArrayOutputStream(44 + pcm.size)
            val byteRate = sampleRate * 2
            val hdr = ByteBuffer.allocate(44).order(ByteOrder.LITTLE_ENDIAN)
            hdr.put("RIFF".toByteArray(Charsets.US_ASCII))
            hdr.putInt(36 + pcm.size)
            hdr.put("WAVE".toByteArray(Charsets.US_ASCII))
            hdr.put("fmt ".toByteArray(Charsets.US_ASCII))
            hdr.putInt(16) // PCM chunk size
            hdr.putShort(1.toShort()) // PCM format
            hdr.putShort(1.toShort()) // mono
            hdr.putInt(sampleRate)
            hdr.putInt(byteRate)
            hdr.putShort(2.toShort()) // block align
            hdr.putShort(16.toShort()) // bits per sample
            hdr.put("data".toByteArray(Charsets.US_ASCII))
            hdr.putInt(pcm.size)
            out.write(hdr.array())
            out.write(pcm)
            return out.toByteArray()
        }
    }
}
