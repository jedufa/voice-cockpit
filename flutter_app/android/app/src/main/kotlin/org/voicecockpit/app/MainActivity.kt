package org.voicecockpit.app

import android.Manifest
import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.ServiceConnection
import android.content.pm.PackageManager
import android.os.Build
import android.os.IBinder
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import io.flutter.embedding.android.FlutterActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.EventChannel
import io.flutter.plugin.common.MethodChannel

class MainActivity : FlutterActivity() {
    companion object {
        private const val CONTROL_CHANNEL = "voice_cockpit/control"
        private const val EVENTS_CHANNEL = "voice_cockpit/events"
        private const val REQ_PERMS = 5101
    }

    private var cockpitService: VoiceCockpitService? = null
    private var serviceBound = false
    private data class CaptureOptions(
        val autoSend: Boolean,
        val silenceSec: Int,
        val handsFree: Boolean,
        val allowSpeaker: Boolean,
    )

    private var eventSink: EventChannel.EventSink? = null
    private var pendingStartUrl: String? = null
    private var pendingServerUrl: String? = null
    private var pendingCaptureOptions: CaptureOptions? = null
    private var pendingPhrases: Map<String, String>? = null
    private var pendingInboxQueue: List<Map<String, Any?>>? = null
    private var pendingPermissionResult: MethodChannel.Result? = null

    private val conn = object : ServiceConnection {
        override fun onServiceConnected(name: ComponentName?, binder: IBinder?) {
            val svc = (binder as? VoiceCockpitService.LocalBinder)?.getService()
            cockpitService = svc
            svc?.setEventListener { evt ->
                eventSink?.success(evt)
            }
            if (svc != null) {
                pendingServerUrl?.let {
                    pendingServerUrl = null
                    svc.setServerUrl(it)
                }
                pendingCaptureOptions?.let {
                    pendingCaptureOptions = null
                    svc.setCaptureOptions(
                        autoSend = it.autoSend,
                        silenceSec = it.silenceSec,
                        handsFree = it.handsFree,
                        allowSpeaker = it.allowSpeaker,
                    )
                }
                pendingPhrases?.let {
                    pendingPhrases = null
                    svc.reflexEngine.config = ReflexPhraseConfig.fromMap(it)
                }
                pendingInboxQueue?.let {
                    pendingInboxQueue = null
                    svc.updateInboxQueue(it)
                }
                pendingStartUrl?.let {
                    pendingStartUrl = null
                    svc.startSession(it)
                }
            }
        }

        override fun onServiceDisconnected(name: ComponentName?) {
            cockpitService?.setEventListener(null)
            cockpitService = null
        }
    }

    override fun configureFlutterEngine(flutterEngine: FlutterEngine) {
        super.configureFlutterEngine(flutterEngine)
        val svcIntent = Intent(this, VoiceCockpitService::class.java)
        bindService(svcIntent, conn, Context.BIND_AUTO_CREATE)
        serviceBound = true

        EventChannel(flutterEngine.dartExecutor.binaryMessenger, EVENTS_CHANNEL).setStreamHandler(
            object : EventChannel.StreamHandler {
                override fun onListen(arguments: Any?, events: EventChannel.EventSink?) {
                    eventSink = events
                    cockpitService?.setEventListener { evt -> eventSink?.success(evt) }
                }

                override fun onCancel(arguments: Any?) {
                    eventSink = null
                    cockpitService?.setEventListener(null)
                }
            }
        )

        MethodChannel(flutterEngine.dartExecutor.binaryMessenger, CONTROL_CHANNEL).setMethodCallHandler { call, result ->
            val svc = cockpitService
            when (call.method) {
                "requestPermissions" -> {
                    val perms = mutableListOf(Manifest.permission.RECORD_AUDIO)
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                        perms.add(Manifest.permission.POST_NOTIFICATIONS)
                    }
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                        perms.add(Manifest.permission.BLUETOOTH_CONNECT)
                    }
                    val missing = perms.filter {
                        ContextCompat.checkSelfPermission(this, it) != PackageManager.PERMISSION_GRANTED
                    }
                    if (missing.isNotEmpty()) {
                        pendingPermissionResult?.success(false)
                        pendingPermissionResult = result
                        ActivityCompat.requestPermissions(this, missing.toTypedArray(), REQ_PERMS)
                    } else {
                        cockpitService?.refreshForegroundServiceType()
                        result.success(true)
                    }
                }
                "startSession" -> {
                    val url = call.argument<String>("serverUrl")
                    startService(Intent(this, VoiceCockpitService::class.java))
                    if (svc != null) {
                        svc.startSession(url)
                    } else {
                        pendingStartUrl = url ?: ""
                    }
                    result.success(true)
                }
                "stopSession" -> {
                    svc?.stopSession()
                    result.success(true)
                }
                "setServerUrl" -> {
                    val url = call.argument<String>("serverUrl").orEmpty()
                    if (svc != null) {
                        svc.setServerUrl(url)
                    } else if (url.isNotBlank()) {
                        pendingServerUrl = url
                    }
                    result.success(true)
                }
                "startCapture" -> {
                    svc?.startCapture(isReplyWindow = false)
                    result.success(true)
                }
                "stopCapture" -> {
                    val send = call.argument<Boolean>("send") ?: true
                    svc?.stopCapture(send = send)
                    result.success(true)
                }
                "sendTextCommand" -> {
                    val text = call.argument<String>("text").orEmpty()
                    svc?.sendTextCommand(text)
                    result.success(true)
                }
                "playCue" -> {
                    svc?.playCue(call.argument<String>("cue").orEmpty())
                    result.success(true)
                }
                "playInboxAudio" -> {
                    svc?.playInboxAudio(
                        call.argument<String>("itemId").orEmpty(),
                        call.argument<String>("audioUrl").orEmpty(),
                        call.argument<String>("headline").orEmpty(),
                    )
                    result.success(true)
                }
                "stopPlayback" -> {
                    svc?.stopPlayback()
                    result.success(true)
                }
                "seekPlayback" -> {
                    svc?.seekPlayback(call.argument<Int>("deltaSec") ?: -30)
                    result.success(true)
                }
                "playNextInbox" -> {
                    svc?.playNextInboxItem()
                    result.success(true)
                }
                "syncInboxQueue" -> {
                    val raw = call.argument<List<Map<String, Any?>>>("items").orEmpty()
                    if (svc != null) {
                        svc.updateInboxQueue(raw)
                    } else {
                        pendingInboxQueue = raw
                    }
                    result.success(true)
                }
                "setPhrases" -> {
                    val map = call.argument<Map<String, String>>("phrases")
                    if (svc != null) {
                        svc.reflexEngine.config = ReflexPhraseConfig.fromMap(map)
                    } else if (map != null) {
                        pendingPhrases = map
                    }
                    result.success(true)
                }
                "setCaptureOptions" -> {
                    val autoSend = call.argument<Boolean>("autoSendOnSilence") ?: true
                    val silenceSec = call.argument<Int>("silenceAutoSendSec") ?: 10
                    val handsFree = call.argument<Boolean>("handsFreeLoop") ?: true
                    val allowSpeaker = call.argument<Boolean>("allowSpeakerKnocks") ?: true
                    if (svc != null) {
                        svc.setCaptureOptions(
                            autoSend = autoSend,
                            silenceSec = silenceSec,
                            handsFree = handsFree,
                            allowSpeaker = allowSpeaker,
                        )
                    } else {
                        pendingCaptureOptions = CaptureOptions(autoSend, silenceSec, handsFree, allowSpeaker)
                    }
                    result.success(true)
                }
                "runAudioRouteSpike" -> {
                    if (svc == null) {
                        result.success(emptyMap<String, Any>())
                    } else {
                        Thread {
                            val report = svc.runAudioRouteSpike()
                            runOnUiThread { result.success(report) }
                        }.start()
                    }
                }
                "runVpnPingProbe" -> {
                    svc?.runVpnPingProbe()
                    result.success(true)
                }
                "runAudioFocusSpike" -> {
                    svc?.runAudioFocusSpike()
                    result.success(true)
                }
                "getDiagnostics" -> {
                    result.success(svc?.getDiagnosticsSnapshot() ?: emptyMap<String, Any>())
                }
                else -> result.notImplemented()
            }
        }
    }

    override fun onRequestPermissionsResult(
        requestCode: Int,
        permissions: Array<out String>,
        grantResults: IntArray,
    ) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode == REQ_PERMS) {
            cockpitService?.refreshForegroundServiceType()
            val hasMic = ContextCompat.checkSelfPermission(this, Manifest.permission.RECORD_AUDIO) ==
                PackageManager.PERMISSION_GRANTED
            pendingPermissionResult?.success(hasMic)
            pendingPermissionResult = null
        }
    }

    override fun onDestroy() {
        pendingPermissionResult = null
        if (serviceBound) {
            cockpitService?.setEventListener(null)
            unbindService(conn)
            serviceBound = false
        }
        super.onDestroy()
    }
}
