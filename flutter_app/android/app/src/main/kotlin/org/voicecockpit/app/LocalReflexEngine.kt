package org.voicecockpit.app

/**
 * Hard-capped 5-phrase local reflex keyword configuration.
 * Note: to prevent Android AudioRecord mic lock contention and BT HFP audio degradation,
 * active capture uses server streaming STT + physical earbud taps by default.
 */
data class ReflexPhraseConfig(
    val wake: String = "hey cockpit",
    val stop: String = "stop now",
    val next: String = "skip next",
    val sendIt: String = "send it",
    val cancel: String = "cancel it",
) {
    fun toMap(): Map<String, String> = mapOf(
        "wake" to wake,
        "stop" to stop,
        "next" to next,
        "sendIt" to sendIt,
        "cancel" to cancel,
    )

    companion object {
        fun fromMap(map: Map<*, *>?): ReflexPhraseConfig {
            if (map == null) return ReflexPhraseConfig()
            return ReflexPhraseConfig(
                wake = (map["wake"] as? String)?.trim().orEmpty().ifEmpty { "hey cockpit" },
                stop = (map["stop"] as? String)?.trim().orEmpty().ifEmpty { "stop now" },
                next = (map["next"] as? String)?.trim().orEmpty().ifEmpty { "skip next" },
                sendIt = (map["sendIt"] as? String)?.trim().orEmpty().ifEmpty { "send it" },
                cancel = (map["cancel"] as? String)?.trim().orEmpty().ifEmpty { "cancel it" },
            )
        }
    }
}

class LocalReflexEngine(
    var config: ReflexPhraseConfig = ReflexPhraseConfig(),
) {
    /** Hard cap of 5 distinct local phrases enforced by design. */
    fun matchPhrase(transcript: String): String? {
        val low = transcript.lowercase().trim()
        if (low.isEmpty()) return null
        return when {
            low.endsWith(config.cancel.lowercase()) -> "cancel"
            low.endsWith(config.sendIt.lowercase()) -> "send_it"
            low == config.stop.lowercase() -> "stop"
            low == config.next.lowercase() -> "next"
            low.contains(config.wake.lowercase()) -> "wake"
            else -> null
        }
    }
}
