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

    fun requestSpeechFocus(duckOthers: Boolean = false, usage: Int = AudioAttributes.USAGE_MEDIA): Boolean {
        abandonFocus()
        val gain = if (duckOthers) {
            AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK
        } else {
            AudioManager.AUDIOFOCUS_GAIN_TRANSIENT
        }
        val attrs = AudioAttributes.Builder()
            .setUsage(usage)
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

    @Suppress("DEPRECATION")
    internal fun openMicrophoneRoute(): MicrophoneRoute {
        val wired = audioManager.getDevices(AudioManager.GET_DEVICES_INPUTS).firstOrNull {
            it.type == AudioDeviceInfo.TYPE_WIRED_HEADSET ||
                it.type == AudioDeviceInfo.TYPE_USB_HEADSET || it.type == AudioDeviceInfo.TYPE_USB_DEVICE
        }
        if (wired != null) return MicrophoneRoute(preferredInput = wired)

        if (audioManager.mode != AudioManager.MODE_NORMAL) return MicrophoneRoute()

        fun restoreMode() {
            if (audioManager.mode == AudioManager.MODE_IN_COMMUNICATION) {
                audioManager.mode = AudioManager.MODE_NORMAL
            }
        }

        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                val candidates = audioManager.availableCommunicationDevices.filter {
                    it.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO || it.type == AudioDeviceInfo.TYPE_BLE_HEADSET
                }
                val currentId = audioManager.communicationDevice?.id
                val device = candidates.firstOrNull { it.id == currentId } ?: candidates.firstOrNull()
                if (device != null) {
                    audioManager.mode = AudioManager.MODE_IN_COMMUNICATION
                    if (audioManager.setCommunicationDevice(device)) {
                        return MicrophoneRoute(bluetooth = true) {
                            runCatching { audioManager.clearCommunicationDevice() }
                            runCatching { restoreMode() }
                        }
                    }
                    restoreMode()
                }
            } else if (audioManager.isBluetoothScoAvailableOffCall &&
                audioManager.getDevices(AudioManager.GET_DEVICES_OUTPUTS).any {
                    it.type == AudioDeviceInfo.TYPE_BLUETOOTH_A2DP || it.type == AudioDeviceInfo.TYPE_BLUETOOTH_SCO
                }) {
                audioManager.mode = AudioManager.MODE_IN_COMMUNICATION
                audioManager.startBluetoothSco()
                return MicrophoneRoute(bluetooth = true) {
                    runCatching { audioManager.stopBluetoothSco() }
                    runCatching { restoreMode() }
                }
            }
        } catch (_: RuntimeException) {
            // Android can withdraw the device or deny Bluetooth access as capture starts.
            runCatching { restoreMode() }
        }
        return MicrophoneRoute()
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
