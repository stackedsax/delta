package io.delta

object PathUtils {
  def normalizePath(raw: String, asUri: Boolean = false): String = try {
    val uri = new java.net.URI(raw)
    if (uri.getScheme == null) raw
    else if (uri.getScheme.equalsIgnoreCase("file")) {
      val p = java.nio.file.Paths.get(uri.normalize()).toAbsolutePath.normalize()
      if (asUri) p.toUri.toString else p.toString
    } else uri.normalize().toString
  } catch { case _: Throwable => raw }
}
