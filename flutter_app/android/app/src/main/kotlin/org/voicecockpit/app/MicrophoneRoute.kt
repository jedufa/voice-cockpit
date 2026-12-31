package org.voicecockpit.app

import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioRecord
import android.media.MediaRecorder
import android.os.SystemClock

internal enum class MicrophoneInput(val label: String) {
    PHONE("Phone microphone"),
    HEADSET("Wired headset microphone"),
    USB("USB microphone"),
    BLUETOOTH("Bluetooth headset microphone"),
    OTHER("Other microphone"),
    UNKNOWN("Microphone route unknown");

    companion object {
        fun current(recorder: AudioRecord): MicrophoneInput = when (recorder.routedDevice?.type) {
            AudioDeviceInfo.TYPE_BUILTIN_MIC -> PHONE
            AudioDeviceInfo.TYPE_WIRED_HEADSET -> HEADSET
            AudioDeviceInfo.TYPE_USB_DEVICE, AudioDeviceInfo.TYPE_USB_HEADSET -> USB
            AudioDeviceInfo.TYPE_BLUETOOTH_SCO, AudioDeviceInfo.TYPE_BLE_HEADSET -> BLUETOOTH
            null, AudioDeviceInfo.TYPE_UNKNOWN -> UNKNOWN
            else -> OTHER
        }
    }
}

/** Audio settings owned by one capture or playback, closed by the service at handoff. */
internal class MicrophoneRoute(
    private val preferredInput: AudioDeviceInfo? = null,
    private val bluetooth: Boolean = false,
    private val releaseRoute: () -> Unit = {},
) {
    private val bluetoothDeadline = SystemClock.elapsedRealtime() + 1_500L

    val playbackUsage: Int
        get() = if (bluetooth) AudioAttributes.USAGE_VOICE_COMMUNICATION else AudioAttributes.USAGE_MEDIA

    fun source(duringPlayback: Boolean): Int =
        if (bluetooth || duringPlayback) MediaRecorder.AudioSource.VOICE_COMMUNICATION
        else MediaRecorder.AudioSource.VOICE_RECOGNITION

    fun configure(recorder: AudioRecord) {
        preferredInput?.let { recorder.setPreferredDevice(it) }
    }

    fun waitingForBluetooth(input: MicrophoneInput): Boolean =
        bluetooth && input != MicrophoneInput.BLUETOOTH && SystemClock.elapsedRealtime() < bluetoothDeadline

    fun close() = releaseRoute()
}
