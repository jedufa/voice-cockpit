package org.voicecockpit.app

import android.media.AudioAttributes
import android.media.AudioFormat
import android.media.AudioTrack
import kotlin.math.PI
import kotlin.math.cos
import kotlin.math.sin

enum class CockpitCue {
    RISING_CHIME,
    INBOX_KNOCK,
    SOFT_TICK,
    OFFLINE_DOUBLE_BEEP,
}

/** Synthesizes the 4 crisp, click-free Hann-windowed cockpit tones in memory. */
object CockpitCues {
    private const val SAMPLE_RATE = 24000

    private val cache: Map<CockpitCue, ShortArray> by lazy {
        mapOf(
            CockpitCue.RISING_CHIME to buildRisingChime(),
            CockpitCue.INBOX_KNOCK to buildInboxKnock(),
            CockpitCue.SOFT_TICK to buildSoftTick(),
            CockpitCue.OFFLINE_DOUBLE_BEEP to buildOfflineDoubleBeep(),
        )
    }

    fun play(cue: CockpitCue) {
        val samples = cache[cue] ?: return
        Thread {
            try {
                val byteCount = samples.size * 2
                val attrs = AudioAttributes.Builder()
                    .setUsage(AudioAttributes.USAGE_MEDIA)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
                    .build()
                val format = AudioFormat.Builder()
                    .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
                    .setSampleRate(SAMPLE_RATE)
                    .setChannelMask(AudioFormat.CHANNEL_OUT_MONO)
                    .build()
                val track = AudioTrack.Builder()
                    .setAudioAttributes(attrs)
                    .setAudioFormat(format)
                    .setBufferSizeInBytes(byteCount.coerceAtLeast(4096))
                    .setTransferMode(AudioTrack.MODE_STATIC)
                    .build()
                track.write(samples, 0, samples.size)
                track.play()
                val durationMs = (samples.size * 1000L) / SAMPLE_RATE
                Thread.sleep(durationMs + 40L)
                track.stop()
                track.release()
            } catch (_: Exception) {
            }
        }.start()
    }

    fun fromWireName(name: String): CockpitCue? = when (name.lowercase()) {
        "rising_chime" -> CockpitCue.RISING_CHIME
        "inbox_knock" -> CockpitCue.INBOX_KNOCK
        "soft_tick" -> CockpitCue.SOFT_TICK
        "offline_double_beep" -> CockpitCue.OFFLINE_DOUBLE_BEEP
        else -> null
    }

    private fun tone(freqHz: Double, durationMs: Int, gain: Double): ShortArray {
        val n = (SAMPLE_RATE * durationMs) / 1000
        val out = ShortArray(n)
        for (i in 0 until n) {
            val t = i.toDouble() / SAMPLE_RATE
            val win = 0.5 * (1.0 - cos(2.0 * PI * i / (n - 1).coerceAtLeast(1)))
            val sample = gain * win * sin(2.0 * PI * freqHz * t)
            out[i] = (sample * 32767.0).toInt().coerceIn(-32767, 32767).toShort()
        }
        return out
    }

    private fun silence(durationMs: Int): ShortArray = ShortArray((SAMPLE_RATE * durationMs) / 1000)

    private fun concat(vararg parts: ShortArray): ShortArray {
        val total = parts.sumOf { it.size }
        val out = ShortArray(total)
        var pos = 0
        for (p in parts) {
            p.copyInto(out, pos)
            pos += p.size
        }
        return out
    }

    private fun buildRisingChime(): ShortArray =
        concat(tone(523.25, 75, 0.28), silence(25), tone(783.99, 120, 0.30))

    private fun buildInboxKnock(): ShortArray =
        concat(tone(392.0, 55, 0.26), silence(45), tone(493.88, 65, 0.22))

    private fun buildSoftTick(): ShortArray =
        tone(660.0, 28, 0.08)

    private fun buildOfflineDoubleBeep(): ShortArray =
        concat(tone(261.63, 95, 0.30), silence(65), tone(220.0, 125, 0.30))
}
