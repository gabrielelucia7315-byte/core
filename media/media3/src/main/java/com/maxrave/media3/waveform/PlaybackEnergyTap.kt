package com.maxrave.media3.waveform

/**
 * The loudness of the last half minute this player decoded, in 5 ms slots keyed by media time,
 * for SimpMusic Connect's delay calibration: what the phone's microphone hears from another device
 * is matched against it. Filled from [PlaybackWaveforms.append] only while [enabled], so it costs
 * nothing the rest of the time.
 */
object PlaybackEnergyTap {
    const val SLOT_MS = 5L
    private const val SLOTS = 8_000 // 40 s
    private const val MAX_TRACKS = 3

    @Volatile
    var enabled: Boolean = false

    private class Ring {
        val index = LongArray(SLOTS) { -1L }
        val sums = DoubleArray(SLOTS)
        val counts = IntArray(SLOTS)
    }

    private val rings = LinkedHashMap<String, Ring>(4, 0.75f, true)

    @Synchronized
    internal fun add(
        mediaId: String,
        slot: Long,
        squares: Double,
        count: Int,
    ) {
        if (slot < 0 || count == 0) return
        val ring =
            rings.getOrPut(mediaId) { Ring() }.also {
                while (rings.size > MAX_TRACKS) rings.remove(rings.keys.first())
            }
        val at = (slot % SLOTS).toInt()
        if (ring.index[at] != slot) {
            ring.index[at] = slot
            ring.sums[at] = 0.0
            ring.counts[at] = 0
        }
        ring.sums[at] += squares
        ring.counts[at] += count
    }

    /** Mean power of [count] slots from [firstSlot] on; NaN where nothing was decoded. */
    @Synchronized
    fun read(
        mediaId: String,
        firstSlot: Long,
        count: Int,
    ): FloatArray {
        val ring = rings[mediaId]
        return FloatArray(count) { i ->
            val slot = firstSlot + i
            if (ring == null || slot < 0) return@FloatArray Float.NaN
            val at = (slot % SLOTS).toInt()
            if (ring.index[at] == slot && ring.counts[at] > 0) (ring.sums[at] / ring.counts[at]).toFloat() else Float.NaN
        }
    }

    @Synchronized
    fun clear() {
        rings.clear()
    }
}
