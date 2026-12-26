package org.voicecockpit.app

import android.content.Context
import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioFocusRequest
import android.media.AudioManager
import android.os.Build

/** Manages transient audio focus and Bluetooth/headset routing inspection. */
class AudioFocusHelper(
    context: Context,
    private val onFocusEvent: (String) -> Unit,
) {
    private val audioManager = context.getSystemService(Context.AUDIO_SERVICE) as AudioManager
    private var currentRequest: AudioFocusRequest? = null

    private val listener = AudioManager.OnAudioFocusChangeListener { change ->
        val label = when (change) {
            AudioManager.AUDIOFOCUS_GAIN -> "AUDIOFOCUS_GAIN"
            AudioManager.AUDIOFOCUS_LOSS -> "AUDIOFOCUS_LOSS"
            AudioManager.AUDIOFOCUS_LOSS_TRANSIENT -> "AUDIOFOCUS_LOSS_TRANSIENT"
            AudioManager.AUDIOFOCUS_LOSS_TRANSIENT_CAN_DUCK -> "AUDIOFOCUS_LOSS_TRANSIENT_CAN_DUCK"
            else -> "AUDIOFOCUS_$change"
        }
        onFocusEvent(label)
    }

    fun requestSpeechFocus(duckOthers: Boolean = false): Boolean {
        abandonFocus()
        val gain = if (duckOthers) {
            AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK
        } else {
            AudioManager.AUDIOFOCUS_GAIN_TRANSIENT
        }
        val attrs = AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_MEDIA)
            .setContentType(if (duckOthers) AudioAttributes.CONTENT_TYPE_SONIFICATION else AudioAttributes.CONTENT_TYPE_SPEECH)
            .build()
        val req = AudioFocusRequest.Builder(gain)
            .setAudioAttributes(attrs)
            .setOnAudioFocusChangeListener(listener)
            .setAcceptsDelayedFocusGain(false)
            .build()
        currentRequest = req
        return audioManager.requestAudioFocus(req) == AudioManager.AUDIOFOCUS_REQUEST_GRANTED
    }

    fun abandonFocus() {
        val req = currentRequest ?: return
        currentRequest = null
        try {
            audioManager.abandonAudioFocusRequest(req)
        } catch (_: Exception) {
        }
    }

    fun getAudioRouteReport(): Map<String, Any> {
        val outputs = audioManager.getDevices(AudioManager.GET_DEVICES_OUTPUTS)
        val inputs = audioManager.getDevices(AudioManager.GET_DEVICES_INPUTS)
        var btA2dp = false
        var btSco = false
        var bleHeadset = false
        var wired = false
        val names = mutableListOf<String>()

        for (d in outputs) {
            when (d.type) {
                AudioDeviceInfo.TYPE_BLUETOOTH_A2DP -> {
                    btA2dp = true
                    names.add("A2DP:${d.productName}")
                }
                AudioDeviceInfo.TYPE_BLUETOOTH_SCO -> {
                    btSco = true
                    names.add("SCO:${d.productName}")
                }
                AudioDeviceInfo.TYPE_WIRED_HEADSET,
                AudioDeviceInfo.TYPE_WIRED_HEADPHONES,
                AudioDeviceInfo.TYPE_USB_HEADSET -> {
                    wired = true
                    names.add("WIRED:${d.productName}")
                }
                else -> {
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && d.type == AudioDeviceInfo.TYPE_BLE_HEADSET) {
                        bleHeadset = true
                        names.add("BLE:${d.productName}")
                    }
                }
            }
        }
        val headsetConnected = btA2dp || btSco || bleHeadset || wired
        val scoActive = @Suppress("DEPRECATION") audioManager.isBluetoothScoOn
        return mapOf(
            "headsetConnected" to headsetConnected,
            "btA2dp" to btA2dp,
            "btSco" to btSco,
            "bleHeadset" to bleHeadset,
            "wired" to wired,
            "scoActive" to scoActive,
            "audioMode" to audioManager.mode,
            "outputDevices" to names,
            "inputCount" to inputs.size,
        )
    }

    fun isHeadsetConnected(): Boolean = getAudioRouteReport()["headsetConnected"] == true
}
