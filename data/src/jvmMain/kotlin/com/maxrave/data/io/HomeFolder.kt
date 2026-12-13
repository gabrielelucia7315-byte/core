package com.maxrave.data.io

import com.maxrave.common.DesktopDataDir
import java.io.File

/**
 * A path under the user's home. A leading `.simpmusic` is read as this app's own data folder
 * ([DesktopDataDir.NAME]), so the Connect build never touches the official app's files.
 */
fun getHomeFolderPath(
    additionalPath: List<String>
): String = System.getProperty("user.home").let {
    if (additionalPath.isEmpty()) {
        it
    } else {
        buildString {
            append(it)
            additionalPath.forEachIndexed { index, path ->
                val segment = if (index == 0 && path == DesktopDataDir.UPSTREAM_NAME) DesktopDataDir.NAME else path
                append(File.separator).append(segment)
            }
        }
    }
}
