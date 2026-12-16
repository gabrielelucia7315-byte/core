package com.maxrave.data.connect

import com.maxrave.common.Config
import com.maxrave.domain.data.model.browse.album.Track
import com.maxrave.domain.data.model.connect.ConnectCommand
import com.maxrave.domain.data.model.connect.ConnectDevice
import com.maxrave.domain.data.model.connect.ConnectState
import com.maxrave.domain.data.model.connect.ConnectStatus
import com.maxrave.domain.data.model.connect.ConnectTrack
import com.maxrave.domain.manager.DataStoreManager
import com.maxrave.domain.mediaservice.handler.MediaPlayerHandler
import com.maxrave.domain.mediaservice.handler.PlayerEvent
import com.maxrave.domain.mediaservice.handler.PlaylistType
import com.maxrave.domain.mediaservice.handler.QueueData
import com.maxrave.domain.mediaservice.handler.RepeatState
import com.maxrave.domain.mediaservice.handler.SimpleMediaState
import com.maxrave.domain.repository.ConnectRepository
import com.maxrave.logger.Logger
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.FlowPreview
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.simpmusic.loginsync.connect.ConnectCrypto
import org.simpmusic.loginsync.connect.ConnectRelayClient
import kotlin.concurrent.Volatile
import kotlin.math.abs
import kotlin.time.Clock
import kotlin.time.TimeSource

private const val TAG = "Connect"

/**
 * SimpMusic Connect, the way Spotify Connect works: every device in the group reports what it is
 * playing, any device can drive any other, and playback can be handed from one to another.
 *
 * Written once in `commonMain` against [MediaPlayerHandler], the one interface Android's and the
 * Desktop's players share — the same route Listen Together's bridge takes.
 *
 * Nothing here mirrors one player onto another. A device only ever changes its own player because
 * another device asked it to, in a message addressed to it, so there is no echo to guard against.
 */
class ConnectRepositoryImpl(
    private val dataStore: DataStoreManager,
    private val handler: MediaPlayerHandler,
    private val client: ConnectRelayClient,
    private val scope: CoroutineScope,
) : ConnectRepository {
    private val _state = MutableStateFlow(ConnectState())
    override val state: StateFlow<ConnectState> = _state.asStateFlow()

    private val volume = ConnectVolume(handler)
    private val devices = mutableMapOf<String, ConnectDevice>()
    private val devicesLock = Mutex()
    private val online = mutableSetOf<String>()
    private val lastHeard = mutableMapOf<String, Long>()

    /**
     * Each device's clock minus this one's, measured with [ConnectWire.Ping]: phones and computers
     * often disagree by seconds, and a position is moved forward by the age its sender stamped.
     */
    private val clockOffsets = mutableMapOf<String, ClockSample>()
    private val pingSentAt = mutableMapOf<String, Long>()

    /** The track whose position was last seen moving forward; see [ConnectWire.State.advancing]. */
    @Volatile private var advancingMediaId: String? = null

    /** Kicks a state report out of the debounce early: seeks, and anything a command changed. */
    private val publishNow = MutableSharedFlow<Unit>(extraBufferCapacity = 8)
    private var key: ByteArray? = null
    private var started = false
    private var heartbeat: Job? = null

    // ─── multi-device mode: one device leads, the others play along with it ───

    /** The devices playing along with this one while it leads. */
    private val followers = MutableStateFlow<List<String>>(emptyList())
    private val followerAddedAt = mutableMapOf<String, Long>()

    /** The device this one plays along with, while it follows. */
    @Volatile private var followingId: String? = null

    @Volatile private var selfDelayMs = 0L

    @Volatile private var syncHeld = false
    private val position = PositionEstimator()
    private var samplerJob: Job? = null
    private var leaderJob: Job? = null
    private var followerJob: Job? = null

    /** Whether this side turned crossfade off for the group, so it is the one to turn it back on. */
    private var suppressedCrossfade = false

    init {
        start()
    }

    private fun start() {
        if (started) return
        started = true
        scope.launch { restore() }
        scope.launch { listen() }
        scope.launch { publishOnChange() }
        scope.launch { publishOnSeek() }
    }

    // ─────────────────────────── setup ───────────────────────────

    private suspend fun restore() {
        val deviceId =
            pref(ConnectPrefs.DEVICE_ID)
                ?: ConnectCrypto.newDeviceId().also { dataStore.putString(ConnectPrefs.DEVICE_ID, it) }
        val name = pref(ConnectPrefs.DEVICE_NAME) ?: connectDefaultDeviceName()
        val server = pref(ConnectPrefs.SERVER_URL) ?: ConnectPrefs.DEFAULT_SERVER_URL
        val code = pref(ConnectPrefs.CODE)?.let(ConnectCrypto::normalizeCode)
        val multi = pref(ConnectPrefs.MULTI_MODE) == "true"
        selfDelayMs = pref(ConnectPrefs.DELAY_MS)?.toLongOrNull()?.coerceIn(-MAX_DELAY_MS, MAX_DELAY_MS) ?: 0L
        _state.update { it.copy(selfId = deviceId, selfName = name, serverUrl = server, multiMode = multi, selfDelayMs = selfDelayMs) }
        connect(code)
    }

    private suspend fun pref(key: String): String? = dataStore.getString(key).first()?.takeIf { it.isNotBlank() }

    /** (Re)connects with the current settings, or goes offline when [code] is null. */
    private suspend fun connect(code: String?) {
        client.stop()
        heartbeat?.cancel()
        devicesLock.withLock {
            devices.clear()
            online.clear()
        }
        if (code == null) {
            key = null
            _state.update { it.copy(status = ConnectStatus.OFF, code = null, devices = emptyList()) }
            return
        }
        val server = _state.value.serverUrl
        _state.update {
            it.copy(
                code = ConnectCrypto.format(code),
                status = if (server.isBlank()) ConnectStatus.NO_SERVER else ConnectStatus.CONNECTING,
                devices = emptyList(),
            )
        }
        if (server.isBlank()) return
        // PBKDF2 is deliberately slow; keep it off the caller's thread.
        val derived = withContext(Dispatchers.Default) { ConnectCrypto.deriveKey(code) }
        key = derived
        client.start(server, derived, _state.value.selfId)
        heartbeat = scope.launch { heartbeat() }
    }

    override suspend fun createGroup(): String {
        val code = ConnectCrypto.newCode()
        joinGroup(code)
        return code
    }

    override suspend fun joinGroup(code: String): Boolean {
        val normalized = ConnectCrypto.normalizeCode(code) ?: return false
        dataStore.putString(ConnectPrefs.CODE, normalized)
        connect(normalized)
        return true
    }

    override suspend fun leaveGroup() {
        send(ConnectWire.Bye)
        delay(200) // let the goodbye leave before the socket does
        dataStore.putString(ConnectPrefs.CODE, "")
        connect(null)
    }

    override suspend fun setDeviceName(name: String) {
        val clean = name.trim().take(40).ifBlank { connectDefaultDeviceName() }
        dataStore.putString(ConnectPrefs.DEVICE_NAME, clean)
        _state.update { it.copy(selfName = clean) }
        publishNow.tryEmit(Unit)
    }

    override suspend fun setServerUrl(url: String) {
        val clean = url.trim()
        dataStore.putString(ConnectPrefs.SERVER_URL, clean)
        _state.update { it.copy(serverUrl = clean.ifBlank { ConnectPrefs.DEFAULT_SERVER_URL }) }
        connect(pref(ConnectPrefs.CODE)?.let(ConnectCrypto::normalizeCode))
    }

    // ─────────────────────────── outgoing ───────────────────────────

    override fun sendCommand(
        deviceId: String,
        command: ConnectCommand,
    ) {
        val wire =
            when (command) {
                is ConnectCommand.SetPlaying -> ConnectWire.Command(if (command.playing) ConnectWire.PLAY else ConnectWire.PAUSE)
                ConnectCommand.Next -> ConnectWire.Command(ConnectWire.NEXT)
                ConnectCommand.Previous -> ConnectWire.Command(ConnectWire.PREVIOUS)
                is ConnectCommand.Seek -> ConnectWire.Command(ConnectWire.SEEK, number = command.positionMs)
                is ConnectCommand.Volume -> ConnectWire.Command(ConnectWire.VOLUME, level = command.volume)
                is ConnectCommand.PlayIndex -> ConnectWire.Command(ConnectWire.PLAY_INDEX, number = command.index.toLong())
                ConnectCommand.ToggleShuffle -> ConnectWire.Command(ConnectWire.SHUFFLE)
                ConnectCommand.ToggleRepeat -> ConnectWire.Command(ConnectWire.REPEAT)
            }
        // Show the change straight away; the device's own report confirms or corrects it.
        scope.launch { optimistic(deviceId, command) }
        send(wire, to = deviceId)
    }

    override fun transfer(
        fromDeviceId: String,
        toDeviceId: String,
    ) {
        if (fromDeviceId == toDeviceId) return
        val self = _state.value.selfId
        if (fromDeviceId == self) {
            scope.launch { handOff(toDeviceId) }
        } else {
            send(ConnectWire.TransferTo(toDeviceId), to = fromDeviceId)
        }
    }

    override fun refresh() {
        send(ConnectWire.Query)
    }

    override fun playOn(
        deviceId: String,
        queue: QueueData.Data,
        index: Int,
        loadType: String,
    ) {
        val tracks = queue.listTracks
        if (index !in tracks.indices) return
        val start = (index - ConnectWire.HANDOFF_TRACKS_BEFORE).coerceAtLeast(0)
        val window = tracks.drop(start).take(ConnectWire.HANDOFF_MAX_TRACKS)
        val message =
            ConnectWire.Handoff(
                tracks = window.map { it.slim() },
                index = index - start,
                positionMs = 0L,
                playing = true,
                sentAt = now(),
                playlistName = queue.playlistName,
                playlistId = queue.playlistId,
                playlistType = queue.playlistType?.name,
                continuation = queue.continuation,
                loadType = loadType,
            )
        if (send(message, to = deviceId)) Logger.i(TAG, "Asked $deviceId to play ${tracks[index].videoId}")
    }

    private fun send(
        message: ConnectWire,
        to: String? = null,
    ): Boolean = client.send(ConnectWire.encode(message), to)

    private suspend fun ownState(): ConnectWire.State =
        withContext(Dispatchers.Main) {
            val item = handler.nowPlaying.value
            val control = handler.controlState.value
            val data = handler.queueData.value?.data
            val tracks = data?.listTracks.orEmpty()
            val index = handler.currentOrderIndex().coerceAtLeast(0)
            val offset = (index - ConnectWire.STATE_QUEUE_BEFORE).coerceAtLeast(0)
            val queueTrack = tracks.getOrNull(index)
            val track =
                if (item == null || item.mediaId.isBlank()) {
                    null
                } else {
                    WireTrack(
                        id = item.mediaId,
                        title = item.metadata.title.orEmpty(),
                        artist = item.metadata.artist.orEmpty(),
                        thumbnail = item.metadata.artworkUri ?: queueTrack?.thumbnails?.lastOrNull()?.url,
                        durationMs = handler.player.duration.coerceAtLeast(0L),
                    )
                }
            ConnectWire.State(
                name = _state.value.selfName,
                platform = connectPlatformName(),
                playing = track != null && handler.player.playWhenReady,
                track = track,
                positionMs = ownPosition(),
                durationMs = handler.player.duration.coerceAtLeast(0L),
                sentAt = now(),
                volume = volume.read(),
                shuffle = control.isShuffle,
                repeat =
                    when (control.repeatState) {
                        RepeatState.All -> 1
                        RepeatState.One -> 2
                        RepeatState.None -> 0
                    },
                queue = tracks.drop(offset).take(ConnectWire.STATE_QUEUE_SIZE).map { it.toWire() },
                queueOffset = offset,
                queueIndex = index,
                advancing = track != null && handler.player.playWhenReady && advancingMediaId == item?.mediaId,
                followers = followers.value.takeIf { it.isNotEmpty() },
                following = followingId,
                delayMs = selfDelayMs.takeIf { it != 0L },
            )
        }

    private suspend fun publish(to: String? = null) {
        if (!client.connected.value) return
        send(ownState(), to)
    }

    /** Reports whenever what another device would show for this one changes. */
    @OptIn(FlowPreview::class)
    private suspend fun publishOnChange() {
        val changes =
            combine(
                handler.nowPlaying.map { it?.mediaId },
                handler.controlState.map { Triple(it.isPlaying, it.isShuffle, it.repeatState) to it.volume },
                handler.queueData.map { q -> q?.data?.listTracks?.size to q?.data?.listTracks?.firstOrNull()?.videoId },
                _state.map { it.selfName },
            ) { a, b, c, d -> listOf(a, b, c, d) }.distinctUntilChanged().map { }
        merge(changes.debounce(PUBLISH_DEBOUNCE_MS), publishNow.debounce(COMMAND_DEBOUNCE_MS)).collect {
            runCatching { publish() }.onFailure { Logger.w(TAG, "Publish failed: ${it.message}") }
        }
    }

    /**
     * A seek changes neither the track nor play/pause, so it is spotted from the progress ticks.
     * The same ticks tell when the position really starts or stops moving: a new track reports
     * "playing" while it is still loading, and another device must not run its clock until the
     * sound starts.
     */
    private suspend fun publishOnSeek() {
        var lastProgress = 0L
        var lastAt = 0L
        var lastMediaId: String? = null
        var stillSince = 0L
        handler.simpleMediaState.collect { mediaState ->
            val mediaId = handler.nowPlaying.value?.mediaId
            if (mediaId != lastMediaId) {
                lastMediaId = mediaId
                advancingMediaId = null
                stillSince = 0L
            }
            val progress = (mediaState as? SimpleMediaState.Progress)?.progress ?: return@collect
            val at = CLOCK.elapsedNow().inWholeMilliseconds
            val expected = lastProgress + if (handler.player.isPlaying) at - lastAt else 0L
            val jumped = lastAt != 0L && abs(progress - expected) > SEEK_DETECT_MS
            val moved = lastAt != 0L && progress > lastProgress
            lastProgress = progress
            lastAt = at
            if (moved) {
                stillSince = 0L
                if (advancingMediaId != mediaId) {
                    advancingMediaId = mediaId
                    publishNow.tryEmit(Unit)
                }
            } else if (advancingMediaId != null) {
                if (stillSince == 0L) {
                    stillSince = at
                } else if (at - stillSince > STALL_DETECT_MS && handler.player.playWhenReady) {
                    advancingMediaId = null
                    publishNow.tryEmit(Unit)
                }
            }
            if (jumped) publishNow.tryEmit(Unit)
        }
    }

    /** Keeps positions honest and catches what has no flow, such as a phone's volume buttons. */
    private suspend fun heartbeat() {
        while (true) {
            delay(HEARTBEAT_MS)
            if (client.connected.value && online.isNotEmpty()) {
                runCatching { publish() }
            }
            pruneSilentDevices()
        }
    }

    // ─────────────────────────── incoming ───────────────────────────

    private suspend fun listen() {
        client.events.collect { event ->
            when (event) {
                is ConnectRelayClient.Event.Connected -> {
                    devicesLock.withLock {
                        online.clear()
                        online.addAll(event.peers)
                        devices.keys.retainAll(online)
                    }
                    _state.update { it.copy(status = ConnectStatus.ONLINE) }
                    emitDevices()
                    // Introduce ourselves and ask everyone already here to do the same.
                    publish()
                    send(ConnectWire.Query)
                }
                is ConnectRelayClient.Event.PeerJoined -> {
                    devicesLock.withLock { online.add(event.id) }
                    publish(to = event.id)
                }
                is ConnectRelayClient.Event.PeerLeft -> forget(event.id)
                is ConnectRelayClient.Event.Disconnected -> {
                    if (key != null && _state.value.status != ConnectStatus.OFF) {
                        _state.update { it.copy(status = ConnectStatus.CONNECTING) }
                    }
                }
                is ConnectRelayClient.Event.Message -> {
                    val message = ConnectWire.decode(event.payload)
                    if (message == null) {
                        Logger.w(TAG, "Unreadable message from ${event.from}")
                    } else {
                        runCatching { onMessage(event.from, message) }
                            .onFailure { Logger.e(TAG, "Failed to handle ${message::class.simpleName}: ${it.message}") }
                    }
                }
            }
        }
    }

    private suspend fun onMessage(
        from: String,
        message: ConnectWire,
    ) {
        when (message) {
            is ConnectWire.State -> {
                remember(from, message)
                checkClock(from)
            }
            is ConnectWire.Ping -> send(ConnectWire.Pong(message.t0, now()), to = from)
            is ConnectWire.Pong -> onPong(from, message)
            ConnectWire.Query -> publish(to = from)
            is ConnectWire.Command -> {
                apply(message)
                publishNow.tryEmit(Unit)
            }
            is ConnectWire.TransferTo -> handOff(message.target)
            is ConnectWire.Handoff -> takeOver(from, message)
            is ConnectWire.GroupEdit -> onGroupEdit(message.deviceId, message.member)
            ConnectWire.Unfollow -> if (followingId == from) stopFollowing(pause = true)
            is ConnectWire.SetDelay -> setOwnDelay(message.delayMs)
            ConnectWire.Bye -> forget(from)
        }
    }

    private suspend fun remember(
        id: String,
        state: ConnectWire.State,
    ) {
        val now = now()
        // The sender stamped its own clock; moved onto this one's when the offset is known, and
        // trusted only within reason either way.
        val age = (now - toLocalClock(id, state.sentAt)).coerceIn(0L, MAX_TRUSTED_AGE_MS)
        val device =
            ConnectDevice(
                id = id,
                name = state.name,
                platform = state.platform,
                isPlaying = state.playing,
                track = state.track?.toDomain(),
                positionMs = state.positionMs,
                positionAtMs = now - age,
                durationMs = state.durationMs,
                volume = state.volume,
                shuffle = state.shuffle,
                repeat = state.repeat,
                queue = state.queue.map { it.toDomain() },
                queueOffset = state.queueOffset,
                queueIndex = state.queueIndex,
                isAdvancing = state.advancing ?: state.playing,
                followers = state.followers.orEmpty(),
                followingId = state.following,
                delayMs = state.delayMs ?: 0L,
            )
        // A follower that says it follows someone else, or no one long after it was asked, left.
        if (id in followers.value) {
            val addedAt = followerAddedAt[id] ?: 0L
            val gone = (state.following != null && state.following != _state.value.selfId) ||
                (state.following == null && now - addedAt > FOLLOW_CONFIRM_MS)
            if (gone) dropFollower(id)
        }
        devicesLock.withLock {
            online.add(id)
            devices[id] = device
            lastHeard[id] = now
        }
        emitDevices()
    }

    private suspend fun forget(id: String) {
        devicesLock.withLock {
            online.remove(id)
            devices.remove(id)
            lastHeard.remove(id)
            clockOffsets.remove(id)
            pingSentAt.remove(id)
        }
        if (id in followers.value) dropFollower(id)
        if (followingId == id) stopFollowing(pause = true)
        emitDevices()
    }

    /** A device that vanished without a goodbye (battery, network) stops being listed. */
    private suspend fun pruneSilentDevices() {
        val now = now()
        val stale =
            devicesLock.withLock {
                lastHeard.filterValues { now - it > SILENT_DEVICE_MS }.keys.toList()
            }
        stale.forEach { forget(it) }
    }

    private suspend fun emitDevices() {
        val list =
            devicesLock.withLock {
                devices.values.sortedWith(compareByDescending<ConnectDevice> { it.isPlaying }.thenBy { it.name.lowercase() })
            }
        _state.update { it.copy(devices = list) }
    }

    private suspend fun optimistic(
        id: String,
        command: ConnectCommand,
    ) {
        devicesLock.withLock {
            val device = devices[id] ?: return
            val now = now()
            devices[id] =
                when (command) {
                    is ConnectCommand.SetPlaying ->
                        device.copy(isPlaying = command.playing, positionMs = device.positionNow(now), positionAtMs = now)
                    is ConnectCommand.Seek -> device.copy(positionMs = command.positionMs, positionAtMs = now)
                    is ConnectCommand.Volume -> device.copy(volume = command.volume)
                    else -> device
                }
        }
        emitDevices()
    }

    /** Applies a command from another device to this one's player. Media3 wants the main thread. */
    private suspend fun apply(command: ConnectWire.Command) {
        Logger.i(TAG, "Remote command: ${command.action}")
        when (command.action) {
            ConnectWire.PLAY -> withContext(Dispatchers.Main) { if (!handler.player.playWhenReady) handler.player.play() }
            ConnectWire.PAUSE -> withContext(Dispatchers.Main) { if (handler.player.playWhenReady) handler.player.pause() }
            ConnectWire.NEXT -> withContext(Dispatchers.Main) { handler.onPlayerEvent(PlayerEvent.Next) }
            ConnectWire.PREVIOUS -> withContext(Dispatchers.Main) { handler.onPlayerEvent(PlayerEvent.Previous) }
            ConnectWire.SEEK -> withContext(Dispatchers.Main) { handler.player.seekTo(command.number.coerceAtLeast(0L)) }
            ConnectWire.VOLUME -> withContext(Dispatchers.Main) { volume.write(command.level) }
            ConnectWire.PLAY_INDEX ->
                withContext(Dispatchers.Main) {
                    val index = command.number.toInt()
                    val size = handler.queueData.value?.data?.listTracks?.size ?: 0
                    if (index in 0 until size) handler.playMediaItemInMediaSource(index)
                }
            ConnectWire.SHUFFLE -> withContext(Dispatchers.Main) { handler.onPlayerEvent(PlayerEvent.Shuffle) }
            ConnectWire.REPEAT -> withContext(Dispatchers.Main) { handler.onPlayerEvent(PlayerEvent.Repeat) }
            else -> Logger.w(TAG, "Unknown command ${command.action}")
        }
    }

    // ─────────────────────────── handoff ───────────────────────────

    /** Gives this device's playback to [target] and stops it here, as Spotify does. */
    private suspend fun handOff(target: String) {
        // Moving playback ends a group this device leads: the others stop with it.
        if (followers.value.isNotEmpty()) stopLeading()
        if (followingId != null) stopFollowing(pause = false)
        val handoff = buildHandoff(follow = false)
        if (handoff == null) {
            Logger.w(TAG, "Nothing to hand off to $target")
            return
        }
        if (send(handoff, to = target)) {
            Logger.i(TAG, "Handed playback to $target")
            withContext(Dispatchers.Main) { handler.player.pause() }
            publishNow.tryEmit(Unit)
        }
    }

    /** This device's queue, track and position, for another device to load. */
    private suspend fun buildHandoff(follow: Boolean): ConnectWire.Handoff? =
        withContext(Dispatchers.Main) {
                val tracks = handler.queueData.value?.data?.listTracks.orEmpty()
                val index = handler.currentOrderIndex()
                if (tracks.isEmpty() || index !in tracks.indices) return@withContext null
                val start = (index - ConnectWire.HANDOFF_TRACKS_BEFORE).coerceAtLeast(0)
                val window = tracks.drop(start).take(ConnectWire.HANDOFF_MAX_TRACKS)
                val data = handler.queueData.value?.data
                ConnectWire.Handoff(
                    tracks = window.map { it.slim() },
                    index = index - start,
                    positionMs = handler.player.currentPosition.coerceAtLeast(0L),
                    playing = if (follow) handler.player.playWhenReady else true,
                    sentAt = now(),
                    playlistName = data?.playlistName,
                    playlistId = data?.playlistId,
                    playlistType = data?.playlistType?.name,
                    continuation = data?.continuation,
                    follow = follow,
                )
            }

    /** Takes over playback another device just gave away. */
    private suspend fun takeOver(
        from: String,
        handoff: ConnectWire.Handoff,
    ) {
        val track = handoff.tracks.getOrNull(handoff.index) ?: return
        if (handoff.follow) {
            // A leader follows no one: the devices that followed this one stop.
            if (followers.value.isNotEmpty()) stopLeading()
            val alreadyPlaying = withContext(Dispatchers.Main) { handler.nowPlaying.value?.mediaId == track.videoId }
            if (followingId != from) startFollowing(from)
            if (alreadyPlaying) return
            Logger.i(TAG, "Playing along with $from: ${track.videoId}")
        } else {
            if (followingId != null) stopFollowing(pause = false)
            Logger.i(TAG, "Taking over ${track.videoId} from $from at ${handoff.positionMs} ms")
        }
        withContext(Dispatchers.Main) {
            handler.reset()
            handler.setQueueData(
                QueueData.Data(
                    listTracks = ArrayList(handoff.tracks),
                    firstPlayedTrack = track,
                    playlistId = handoff.playlistId,
                    playlistName = handoff.playlistName,
                    playlistType =
                        handoff.playlistType
                            ?.let { name -> PlaylistType.entries.firstOrNull { it.name == name } }
                            ?: PlaylistType.PLAYLIST,
                    continuation = handoff.continuation,
                ),
            )
            handler.loadMediaItem(track, handoff.loadType ?: Config.PLAYLIST_CLICK, handoff.index)
        }
        // The position is applied once the track is really loaded: a seek into a player that has
        // not prepared it yet is dropped, and the song would start from the top.
        val loaded =
            withTimeoutOrNull(LOAD_TIMEOUT_MS) {
                while (true) {
                    val ready =
                        withContext(Dispatchers.Main) {
                            handler.nowPlaying.value?.mediaId == track.videoId && handler.player.duration > 0
                        }
                    if (ready) break
                    delay(100)
                }
            } != null
        if (!loaded) {
            Logger.w(TAG, "Handoff track did not load in time; it plays from the start")
            return
        }
        // Playing along: the follower loop finds the leader's spot and keeps it.
        if (handoff.follow) {
            publishNow.tryEmit(Unit)
            return
        }
        // The giving device paused the moment it handed over, so the song resumes exactly where it
        // stopped there: no time is added for the trip or for loading here.
        val target = handoff.positionMs
        if (target > RESUME_THRESHOLD_MS) {
            withContext(Dispatchers.Main) { handler.player.seekTo(target) }
            // A seek sent while a player is still settling can be dropped, and the queue being built
            // around the track can restart it; watch the first seconds and seek again if it did.
            val watchUntil = now() + HANDOFF_WATCH_MS
            var reseeks = 0
            var playedFrom = now()
            while (now() < watchUntil && reseeks < HANDOFF_MAX_RESEEKS) {
                delay(HANDOFF_WATCH_STEP_MS)
                val (sameTrack, position) =
                    withContext(Dispatchers.Main) {
                        (handler.nowPlaying.value?.mediaId == track.videoId) to handler.player.currentPosition
                    }
                if (!sameTrack) break
                val expected = target + if (handoff.playing) now() - playedFrom else 0L
                if (position < target - HANDOFF_RESTART_TOLERANCE_MS) {
                    reseeks++
                    Logger.w(TAG, "Handoff position lost ($position ms), seeking back to $target ms")
                    withContext(Dispatchers.Main) { handler.player.seekTo(target) }
                    playedFrom = now()
                } else if (position > expected + HANDOFF_RESTART_TOLERANCE_MS * 4) {
                    break
                }
            }
        }
        withContext(Dispatchers.Main) {
            if (!handoff.playing) handler.player.pause()
        }
        publishNow.tryEmit(Unit)
    }

    // ─────────────────────────── multi-device ───────────────────────────

    override suspend fun setMultiMode(enabled: Boolean) {
        dataStore.putString(ConnectPrefs.MULTI_MODE, enabled.toString())
        _state.update { it.copy(multiMode = enabled) }
    }

    override fun setGroupMember(
        leaderId: String,
        deviceId: String,
        member: Boolean,
    ) {
        if (leaderId == deviceId) return
        if (leaderId == _state.value.selfId) {
            scope.launch { onGroupEdit(deviceId, member) }
        } else {
            // Showing it at once; the leader's report confirms it.
            scope.launch {
                devicesLock.withLock {
                    val leader = devices[leaderId] ?: return@withLock
                    devices[leaderId] =
                        leader.copy(followers = if (member) (leader.followers - deviceId) + deviceId else leader.followers - deviceId)
                }
                emitDevices()
            }
            send(ConnectWire.GroupEdit(deviceId, member), to = leaderId)
        }
    }

    override fun setDelay(
        deviceId: String,
        delayMs: Long,
    ) {
        val clean = delayMs.coerceIn(-MAX_DELAY_MS, MAX_DELAY_MS)
        if (deviceId == _state.value.selfId) {
            scope.launch { setOwnDelay(clean) }
        } else {
            scope.launch {
                devicesLock.withLock { devices[deviceId]?.let { devices[deviceId] = it.copy(delayMs = clean) } }
                emitDevices()
            }
            send(ConnectWire.SetDelay(clean), to = deviceId)
        }
    }

    override fun holdSync(held: Boolean) {
        syncHeld = held
    }

    private suspend fun setOwnDelay(delayMs: Long) {
        val clean = delayMs.coerceIn(-MAX_DELAY_MS, MAX_DELAY_MS)
        selfDelayMs = clean
        dataStore.putString(ConnectPrefs.DELAY_MS, clean.toString())
        _state.update { it.copy(selfDelayMs = clean) }
        publishNow.tryEmit(Unit)
    }

    /** On the leader: [deviceId] joins or leaves the devices playing along. */
    private suspend fun onGroupEdit(
        deviceId: String,
        member: Boolean,
    ) {
        if (deviceId == _state.value.selfId) return
        if (member) {
            if (followingId != null) stopFollowing(pause = false)
            val handoff = buildHandoff(follow = true)
            if (handoff == null) {
                Logger.w(TAG, "Nothing playing for $deviceId to follow")
                return
            }
            if (!send(handoff, to = deviceId)) return
            followerAddedAt[deviceId] = now()
            followers.update { (it - deviceId) + deviceId }
            Logger.i(TAG, "$deviceId plays along")
            startLeading()
        } else {
            send(ConnectWire.Unfollow, to = deviceId)
            dropFollower(deviceId)
        }
        syncGroupState()
        publishNow.tryEmit(Unit)
    }

    private fun dropFollower(id: String) {
        followers.update { it - id }
        followerAddedAt.remove(id)
        if (followers.value.isEmpty()) {
            leaderJob?.cancel()
            leaderJob = null
            releaseGroupPlayback()
        }
        syncGroupState()
    }

    private fun startLeading() {
        holdGroupPlayback()
        if (leaderJob?.isActive == true) return
        leaderJob =
            scope.launch {
                var lastMediaId = withContext(Dispatchers.Main) { handler.nowPlaying.value?.mediaId }
                var lastPublish = 0L
                while (followers.value.isNotEmpty()) {
                    delay(LEADER_TICK_MS)
                    val mediaId = withContext(Dispatchers.Main) { handler.nowPlaying.value?.mediaId }
                    if (mediaId != null && mediaId != lastMediaId) {
                        lastMediaId = mediaId
                        // A new track: the followers load it now rather than when their own queue ends.
                        buildHandoff(follow = true)?.let { handoff -> followers.value.forEach { send(handoff, to = it) } }
                    }
                    val now = now()
                    if (now - lastPublish >= LEADER_PUBLISH_MS) {
                        lastPublish = now
                        runCatching { publish() }
                    }
                }
            }
    }

    private suspend fun stopLeading() {
        val list = followers.value
        list.forEach { send(ConnectWire.Unfollow, to = it) }
        list.forEach { dropFollower(it) }
    }

    private fun startFollowing(leader: String) {
        followingId = leader
        holdGroupPlayback()
        syncGroupState()
        followerJob?.cancel()
        followerJob = scope.launch { follow(leader) }
    }

    private suspend fun stopFollowing(pause: Boolean) {
        val was = followingId ?: return
        Logger.i(TAG, "Stopped playing along with $was")
        followingId = null
        followerJob?.cancel()
        followerJob = null
        releaseGroupPlayback()
        syncGroupState()
        if (pause) withContext(Dispatchers.Main) { handler.player.pause() }
        publishNow.tryEmit(Unit)
    }

    private fun syncGroupState() {
        _state.update { it.copy(followers = followers.value, followingId = followingId) }
    }

    /** While grouped: no crossfade (it overlaps two tracks), and the position sampled finely. */
    private fun holdGroupPlayback() {
        scope.launch(Dispatchers.Main) {
            if (!handler.player.crossfadeSuppressed) {
                handler.player.crossfadeSuppressed = true
                suppressedCrossfade = true
            }
        }
        if (samplerJob?.isActive == true) return
        samplerJob =
            scope.launch(Dispatchers.Main) {
                while (true) {
                    position.sample(
                        raw = handler.player.currentPosition.coerceAtLeast(0L),
                        mediaId = handler.nowPlaying.value?.mediaId,
                        playing = handler.player.isPlaying,
                        at = monoNow(),
                    )
                    delay(SAMPLE_MS)
                }
            }
    }

    private fun releaseGroupPlayback() {
        if (followingId != null || followers.value.isNotEmpty()) return
        samplerJob?.cancel()
        samplerJob = null
        if (suppressedCrossfade) {
            suppressedCrossfade = false
            scope.launch(Dispatchers.Main) { handler.player.crossfadeSuppressed = false }
        }
    }

    /** Where this player is, read finely while grouped: mpv reports its position in coarse steps. */
    private fun ownPosition(): Long {
        val raw = handler.player.currentPosition.coerceAtLeast(0L)
        if (samplerJob?.isActive != true) return raw
        return position.estimate(monoNow(), handler.nowPlaying.value?.mediaId) ?: raw
    }

    /**
     * Keeps this device on the leader's spot: mirrors play and pause, and seeks when it drifts more
     * than [SYNC_TOLERANCE_MS] from where the leader is (moved by both devices' delays). A seek
     * itself takes time to land, so the lead it adds is learned from how far off the last one was.
     */
    private suspend fun follow(leaderId: String) {
        var missingSince = 0L
        var mismatchSince = 0L
        var askedAgainAt = 0L
        var lastSeekAt = 0L
        var settling = false
        var lead = INITIAL_SEEK_LEAD_MS
        while (followingId == leaderId) {
            delay(FOLLOW_TICK_MS)
            val now = now()
            val leader = devicesLock.withLock { devices[leaderId] }
            if (leader == null) {
                if (missingSince == 0L) missingSince = now
                if (now - missingSince > LEADER_MISSING_MS) {
                    scope.launch { stopFollowing(pause = true) }
                    return
                }
                continue
            }
            missingSince = 0L
            val leaderTrack = leader.track?.videoId ?: continue
            val (ownId, ownPlaying, duration) =
                withContext(Dispatchers.Main) {
                    Triple(handler.nowPlaying.value?.mediaId, handler.player.playWhenReady, handler.player.duration)
                }
            if (ownId != leaderTrack) {
                if (mismatchSince == 0L) mismatchSince = now
                // The leader sends its new track itself; ask again if it never came.
                if (now - mismatchSince > TRACK_MISMATCH_MS && now - askedAgainAt > TRACK_MISMATCH_MS) {
                    askedAgainAt = now
                    send(ConnectWire.GroupEdit(_state.value.selfId, true), to = leaderId)
                }
                continue
            }
            mismatchSince = 0L
            if (leader.isPlaying != ownPlaying) {
                withContext(Dispatchers.Main) { if (leader.isPlaying) handler.player.play() else handler.player.pause() }
                continue
            }
            if (syncHeld || !leader.isPlaying || !leader.isAdvancing) continue
            // The estimator is only touched on the main thread, where it is sampled.
            val own =
                withContext(Dispatchers.Main) {
                    val mono = monoNow()
                    if (position.isMoving(mono, ownId)) position.estimate(mono, ownId) else null
                } ?: continue
            val expected = leader.positionNow(now) - (selfDelayMs - leader.delayMs)
            val error = own - expected
            if (settling) {
                if (now - lastSeekAt < SEEK_SETTLE_MS) continue
                settling = false
                lead = (lead - error).coerceIn(-MAX_SEEK_LEAD_MS, MAX_SEEK_LEAD_MS)
                Logger.d(TAG, "Sync: ${error}ms off after seek, lead now ${lead}ms")
            }
            if (abs(error) <= SYNC_TOLERANCE_MS || now - lastSeekAt < SEEK_GAP_MS) continue
            val target = expected + lead
            if (target < 0 || (duration > 0 && target > duration - END_GUARD_MS)) continue
            Logger.d(TAG, "Sync: ${error}ms off the leader, seeking to $target")
            withContext(Dispatchers.Main) { handler.player.seekTo(target) }
            lastSeekAt = now
            settling = true
        }
    }

    private fun monoNow(): Long = CLOCK.elapsedNow().inWholeMilliseconds

    // ─────────────────────────── mapping ───────────────────────────

    private fun Track.toWire(): WireTrack =
        WireTrack(
            id = videoId,
            title = title,
            artist = artists?.joinToString(", ") { it.name }.orEmpty(),
            thumbnail = thumbnails?.lastOrNull()?.url,
            durationMs = (durationSeconds?.toLong() ?: 0L) * 1000L,
        )

    /** One thumbnail and no feedback tokens: a handoff has 64 KB for the whole queue. */
    private fun Track.slim(): Track = copy(thumbnails = thumbnails?.takeLast(1), feedbackTokens = null)

    private fun WireTrack.toDomain(): ConnectTrack =
        ConnectTrack(
            videoId = id,
            title = title,
            artist = artist,
            thumbnail = thumbnail,
            durationMs = durationMs,
        )

    private fun now(): Long = Clock.System.now().toEpochMilliseconds()

    // ─────────────────────────── clocks ───────────────────────────

    /** Asks [id] for its clock when this device has no fresh measure of it. */
    private suspend fun checkClock(id: String) {
        val now = now()
        val due =
            devicesLock.withLock {
                val sample = clockOffsets[id]
                val fresh = sample != null && now - sample.measuredAt < CLOCK_RECHECK_MS
                val asked = pingSentAt[id]?.let { now - it < CLOCK_PING_GAP_MS } == true
                if (fresh || asked) {
                    false
                } else {
                    pingSentAt[id] = now
                    true
                }
            }
        if (due) send(ConnectWire.Ping(now), to = id)
    }

    /** NTP's arithmetic over the relay: the peer read its clock halfway through the round trip. */
    private suspend fun onPong(
        from: String,
        pong: ConnectWire.Pong,
    ) {
        val t3 = now()
        val rtt = t3 - pong.t0
        if (rtt < 0 || rtt > MAX_CLOCK_RTT_MS) return
        val offset = pong.t1 - (pong.t0 + t3) / 2
        val samples =
            devicesLock.withLock {
                val old = clockOffsets[from]
                val count = (old?.samples ?: 0) + 1
                // A quicker round trip is a tighter measure; an old one is replaced regardless.
                clockOffsets[from] =
                    if (old == null || rtt <= old.rttMs || t3 - old.measuredAt > CLOCK_RECHECK_MS / 2) {
                        ClockSample(offset, rtt, t3, count)
                    } else {
                        ClockSample(old.offsetMs, old.rttMs, old.measuredAt, count)
                    }
                pingSentAt.remove(from)
                count
            }
        Logger.i(TAG, "Clock of $from is $offset ms from ours (round trip $rtt ms)")
        // A second, quick sample usually beats the first, sent while the relay was waking up.
        if (samples < 2) send(ConnectWire.Ping(now()), to = from)
    }

    private fun toLocalClock(
        id: String,
        peerTime: Long,
    ): Long = peerTime - (clockOffsets[id]?.offsetMs ?: 0L)

    private class ClockSample(
        val offsetMs: Long,
        val rttMs: Long,
        val measuredAt: Long,
        val samples: Int,
    )

    private companion object {
        val CLOCK = TimeSource.Monotonic.markNow()
        const val PUBLISH_DEBOUNCE_MS = 400L
        const val COMMAND_DEBOUNCE_MS = 250L
        const val HEARTBEAT_MS = 15_000L
        const val SILENT_DEVICE_MS = 50_000L
        const val SEEK_DETECT_MS = 2_500L
        const val MAX_TRUSTED_AGE_MS = 5_000L
        const val STALL_DETECT_MS = 800L
        const val HANDOFF_WATCH_MS = 8_000L
        const val HANDOFF_WATCH_STEP_MS = 300L
        const val HANDOFF_MAX_RESEEKS = 3
        const val HANDOFF_RESTART_TOLERANCE_MS = 2_500L
        const val CLOCK_RECHECK_MS = 300_000L
        const val CLOCK_PING_GAP_MS = 10_000L
        const val MAX_CLOCK_RTT_MS = 3_000L
        const val LOAD_TIMEOUT_MS = 20_000L
        const val RESUME_THRESHOLD_MS = 1_500L
        const val MAX_DELAY_MS = 2_000L
        const val FOLLOW_CONFIRM_MS = 20_000L
        const val LEADER_TICK_MS = 250L
        const val LEADER_PUBLISH_MS = 2_000L
        const val SAMPLE_MS = 40L
        const val FOLLOW_TICK_MS = 400L
        const val LEADER_MISSING_MS = 15_000L
        const val TRACK_MISMATCH_MS = 8_000L
        const val SYNC_TOLERANCE_MS = 60L
        const val SEEK_GAP_MS = 3_000L
        const val SEEK_SETTLE_MS = 1_500L
        const val INITIAL_SEEK_LEAD_MS = 150L
        const val MAX_SEEK_LEAD_MS = 1_500L
        const val END_GUARD_MS = 1_500L
    }
}

/**
 * This player's position between reads. mpv moves its position a few times a second in steps of a
 * quarter second or more, so the moment a reading CHANGES is the moment it is true; between changes
 * the position runs on from there. Media3's reads are fine-grained and simply change every sample.
 * Used on the main thread only.
 */
internal class PositionEstimator {
    private var mediaId: String? = null
    private var lastRaw = -1L
    private var anchorPos = 0L
    private var anchorAt = 0L
    private var playing = false
    private var movedAt = 0L

    fun sample(
        raw: Long,
        mediaId: String?,
        playing: Boolean,
        at: Long,
    ) {
        if (mediaId != this.mediaId) {
            this.mediaId = mediaId
            lastRaw = -1L
            movedAt = 0L
        }
        if (raw != lastRaw) {
            if (lastRaw >= 0 && raw > lastRaw && raw - lastRaw < MAX_STEP_MS) movedAt = at
            lastRaw = raw
            anchorPos = raw
            anchorAt = at
        } else if (!playing || !this.playing) {
            anchorAt = at
        }
        this.playing = playing
    }

    fun estimate(
        at: Long,
        mediaId: String?,
    ): Long? {
        if (mediaId == null || mediaId != this.mediaId || lastRaw < 0) return null
        if (!playing) return anchorPos
        return anchorPos + (at - anchorAt).coerceIn(0L, MAX_RUN_MS)
    }

    fun isMoving(
        at: Long,
        mediaId: String?,
    ): Boolean = mediaId == this.mediaId && playing && movedAt > 0 && at - movedAt < MAX_STILL_MS

    private companion object {
        const val MAX_STEP_MS = 1_500L
        const val MAX_RUN_MS = 1_000L
        const val MAX_STILL_MS = 1_200L
    }
}
