package com.maxrave.data.connect

/** DataStore keys for SimpMusic Connect. Device-bound: none of these may ride along in a sync. */
object ConnectPrefs {
    /** The group's code, normalized (16 characters, no dashes). Absent = not set up. */
    const val CODE = "connect_code"
    const val DEVICE_ID = "connect_device_id"
    const val DEVICE_NAME = "connect_device_name"
    const val SERVER_URL = "connect_server_url"
    const val MULTI_MODE = "connect_multi_mode"
    const val DELAY_MS = "connect_delay_ms"

    /**
     * The relay used when the user has not set one. Empty until the relay in `server/connect-relay`
     * is deployed; then the address goes here so new installs need no setup beyond the code.
     */
    const val DEFAULT_SERVER_URL = "https://simpmusic-connect-relay.gabriele-lucia7315.workers.dev"
}
