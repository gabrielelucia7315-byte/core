package com.maxrave.common

/**
 * The folder under the user's home that holds the Desktop app's settings, database, logs and caches.
 *
 * SimpMusic Connect is installed beside the official SimpMusic, so it keeps its own folder: sharing
 * `~/.simpmusic` would let the two apps overwrite each other's settings and database.
 */
object DesktopDataDir {
    const val NAME = ".simpmusic-connect"

    /** What the official app uses, and every path in this codebase was written against. */
    const val UPSTREAM_NAME = ".simpmusic"
}
