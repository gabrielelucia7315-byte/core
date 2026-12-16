package com.maxrave.media3.service

import androidx.media3.common.Player
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

/**
 * A player the media session shows instead of the local one, for as long as it is set: SimpMusic
 * Connect puts the device of the group that is playing here, while this one plays nothing, so the
 * notification and the lock screen show and drive that device. Null gives the local player back.
 *
 * Must run on the main looper, the session's own.
 */
object SessionPlayerOverride {
    private val _player = MutableStateFlow<Player?>(null)
    val player: StateFlow<Player?> = _player.asStateFlow()

    fun set(player: Player?) {
        _player.value = player
    }
}
