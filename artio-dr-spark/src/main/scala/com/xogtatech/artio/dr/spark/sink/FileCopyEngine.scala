/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.spark.sink

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, FSDataOutputStream, Path}

import java.io.InputStream
import java.net.URI
import java.security.{DigestInputStream, MessageDigest}
import org.slf4j.LoggerFactory

/**
 * Shared stream-based copy + SHA-256 computation used by every FileSystem-backed
 * [[com.xogtatech.artio.dr.spark.SparkCopySink]].
 *
 * Keeps the following invariants:
 *
 *   1. Never loads the full file into memory. Streams with a bounded buffer.
 *   2. Computes SHA-256 on the source bytes as they are being copied —
 *      one I/O pass for both copy and checksum, no second read.
 *   3. Uses Hadoop's FileSystem API throughout, so S3 (s3a://), Azure (abfss://),
 *      GCS (gs://), HDFS (hdfs://), and local FS (file://) all work via the
 *      same code path — no per-cloud-vendor SDK surface.
 *   4. Obtains FileSystem handles via the per-JVM FileSystems cache (see
 *      FileSystems.scala). One handle per (scheme, authority) per executor —
 *      tolerates Hadoop's cache-poisoning footgun and eliminates cache-lock
 *      contention on the hot per-task path.
 */
object FileCopyEngine {

  private val log = LoggerFactory.getLogger(getClass)

  private val BufferSize = 128 * 1024  // 128 KB — good fit for HDFS block reads

  final case class CopyResult(bytesTransferred: Long, sha256Hex: String)

  /**
   * Stream-copy srcUri to dstUri with SHA-256 computed during the transfer.
   * Overwrites the destination if it exists (idempotent retry semantics).
   *
   * Source and destination can be in different file systems (HDFS → S3, etc.).
   */
  /**
   * Retry budget for the closed-FS invariant breach, configurable via
   * -Dartio.dr.fsClosedRetries (default 1). This retry is SCOPED to
   * "Filesystem closed" only — transient network/throttling errors are the
   * store connector's job (s3a retries throttling with exponential backoff
   * internally: fs.s3a.retry.limit / fs.s3a.retry.throttle.*; abfs and
   * hdfs clients likewise), and whole-task failures land in the spill/retry
   * path. Stacking a generic retry loop here would multiply the layers.
   */
  private val fsClosedRetries: Int =
    Integer.getInteger("artio.dr.fsClosedRetries", 1)

  def copyWithChecksum(srcUri: URI, dstUri: URI, conf: Configuration,
                       scope: String = ""): CopyResult = {
    var attempt = 0
    while (true) {
      try {
        return copyWithChecksumOnce(srcUri, dstUri, conf, scope)
      } catch {
        case e: java.io.IOException if isFilesystemClosed(e) && attempt < fsClosedRetries =>
          attempt += 1
          FileSystems.invalidate(srcUri, scope)
          FileSystems.invalidate(dstUri, scope)
          log.warn(s"Closed-FS retry $attempt/$fsClosedRetries for $srcUri -> $dstUri")
      }
    }
    throw new IllegalStateException("unreachable")
  }

  private def copyWithChecksumOnce(srcUri: URI, dstUri: URI, conf: Configuration,
                                   scope: String): CopyResult =
    copyStream(srcUri, dstUri, conf, scope, overwrite = true)

  /**
   * WORM (write-once) copy for immutability-protected targets (S3 Object
   * Lock, Azure immutable blob policies). Never overwrites an existing
   * object: the first write of a logical path lands at the path itself;
   * subsequent writes (file changed on primary) land at
   * {@code <path>@g<txId>} — a generation-suffixed physical key. The
   * returned physical URI is recorded in the WORM journal so restore
   * tooling can materialize the latest generation per logical path.
   *
   * Rationale: Azure time-based immutability policies reject ANY overwrite
   * or delete outright, and relying on S3 versioning semantics makes the
   * physical layout store-specific. Generation-suffixed keys give one
   * portable layout across every Hadoop-FS-compatible object store.
   */
  def copyWorm(srcUri: URI, dstUri: URI, txId: Long, conf: Configuration,
               scope: String): (URI, CopyResult) = {
    val dstFs = FileSystems.get(dstUri, conf, scope)
    val target =
      if (!dstFs.exists(new Path(dstUri))) dstUri
      else URI.create(dstUri.toString + "@g" + txId)
    val r = copyStream(srcUri, target, conf, scope, overwrite = false)
    (target, r)
  }

  private def copyStream(srcUri: URI, dstUri: URI, conf: Configuration,
                         scope: String, overwrite: Boolean): CopyResult = {
    val srcFs = FileSystems.get(srcUri, conf, scope)
    val dstFs = FileSystems.get(dstUri, conf, scope)

    val srcPath = new Path(srcUri)
    val dstPath = new Path(dstUri)

    // Ensure parent directory exists on target. HDFS FileSystem.create() creates
    // parents by default but S3A/ABFS prefix-only semantics mean the mkdirs is
    // a no-op on object stores — safe to call unconditionally.
    val parent = dstPath.getParent
    if (parent != null && !dstFs.exists(parent)) {
      dstFs.mkdirs(parent)
    }

    // Capture source attributes BEFORE the copy so we can stamp them onto the
    // target after. Without this, every file on DR ends up owned by the
    // daemon/executor user with default permissions — useless for failover.
    val srcStatus =
      try Some(srcFs.getFileStatus(srcPath))
      catch { case _: java.io.FileNotFoundException => None }

    val md = MessageDigest.getInstance("SHA-256")

    val rawIn: FSDataInputStream = srcFs.open(srcPath)
    val digesting: DigestInputStream = new DigestInputStream(rawIn, md)
    val out: FSDataOutputStream     = dstFs.create(dstPath, overwrite)

    var total = 0L
    try {
      total = transfer(digesting, out)
      out.hflush()
    } finally {
      safeClose(digesting)
      safeClose(out)
    }

    val sourceDigest = bytesToHex(md.digest())

    // Stamp source attributes onto the target. Best-effort per attribute:
    // setOwner requires target-cluster superuser; if the daemon principal
    // lacks it, we log once per failure kind rather than failing the copy —
    // permissions matter more than ownership for most failover scenarios and
    // the audit row records the copy either way.
    srcStatus.foreach { st =>
      try dstFs.setPermission(dstPath, st.getPermission)
      catch { case e: Exception =>
        log.warn(s"setPermission failed for $dstPath: ${e.getMessage}") }
      try dstFs.setOwner(dstPath, st.getOwner, st.getGroup)
      catch { case e: Exception =>
        log.debug(s"setOwner failed for $dstPath (needs superuser on target): ${e.getMessage}") }
      try dstFs.setTimes(dstPath, st.getModificationTime, st.getAccessTime)
      catch { case e: Exception =>
        log.debug(s"setTimes failed for $dstPath: ${e.getMessage}") }
    }

    // Optional end-to-end verification: re-read the target and compare
    // digests. Doubles target-cluster read I/O — off by default, enabled per
    // sink via verifyAfterCopy for deployments that want provable integrity.
    if (verifyAfterCopy) {
      val vmd = MessageDigest.getInstance("SHA-256")
      val vin = new DigestInputStream(dstFs.open(dstPath), vmd)
      try {
        val buf = new Array[Byte](262144)
        while (vin.read(buf) > 0) {}
      } finally safeClose(vin)
      val targetDigest = bytesToHex(vmd.digest())
      if (targetDigest != sourceDigest) {
        throw new java.io.IOException(
          s"Post-copy verification FAILED for $dstPath: source SHA-256 $sourceDigest != " +
          s"target SHA-256 $targetDigest. Target file is corrupt; task will be retried.")
      }
    }

    CopyResult(total, sourceDigest)
  }

  /**
   * When true, every copy is followed by a full read-back of the target and a
   * digest comparison. Enabled by launching executors with
   * {@code -Dartio.dr.verifyAfterCopy=true}
   * (spark.executor.extraJavaOptions). Doubles target read I/O — intended for
   * deployments that need provable end-to-end integrity, or temporarily while
   * commissioning a new target.
   */
  @volatile var verifyAfterCopy: Boolean =
    java.lang.Boolean.getBoolean("artio.dr.verifyAfterCopy")

  /**
   * Re-stamp the CURRENT source attributes (permission, owner/group, times)
   * onto the corresponding target path. Maps to HDFS METADATA events.
   * Idempotent and convergent: reads live source state, so replaying an old
   * event after a newer change still lands the newest attributes.
   * Silently no-ops when either side is missing (path since deleted — a
   * later UNLINK task in the stream owns that transition).
   */
  def setAttrsTarget(srcUri: URI, dstUri: URI, conf: Configuration, scope: String = ""): Boolean = {
    val srcFs = FileSystems.get(srcUri, conf, scope)
    val dstFs = FileSystems.get(dstUri, conf, scope)
    val srcPath = new Path(srcUri)
    val dstPath = new Path(dstUri)

    val st =
      try srcFs.getFileStatus(srcPath)
      catch { case _: java.io.FileNotFoundException => return false }
    if (!dstFs.exists(dstPath)) return false

    try dstFs.setPermission(dstPath, st.getPermission)
    catch { case e: Exception =>
      log.warn(s"setPermission failed for $dstPath: ${e.getMessage}") }
    try dstFs.setOwner(dstPath, st.getOwner, st.getGroup)
    catch { case e: Exception =>
      log.debug(s"setOwner failed for $dstPath (needs superuser on target): ${e.getMessage}") }
    try dstFs.setTimes(dstPath, st.getModificationTime, st.getAccessTime)
    catch { case e: Exception =>
      log.debug(s"setTimes failed for $dstPath: ${e.getMessage}") }
    true
  }

  /** Source file length, or -1 if missing. */
  def sourceLength(srcUri: URI, conf: Configuration, scope: String): Long = {
    val fs = FileSystems.get(srcUri, conf, scope)
    try fs.getFileStatus(new Path(srcUri)).getLen
    catch { case _: java.io.FileNotFoundException => -1L }
  }

  /**
   * Latest WORM generation for a logical target: the base path or the
   * highest @g<txId> suffix. Returns (physicalUri, length) or None.
   * Rescue-path helper — one globStatus per file, acceptable for reseeds.
   */
  def wormLatestGeneration(dstUri: URI, conf: Configuration, scope: String): Option[(URI, Long)] = {
    val fs = FileSystems.get(dstUri, conf, scope)
    val base = new Path(dstUri)
    var best: Option[(URI, Long, Long)] = None   // (uri, len, gen)
    if (fs.exists(base)) {
      val st = fs.getFileStatus(base)
      if (st.isFile) best = Some((dstUri, st.getLen, -1L))
    }
    val gens = try fs.globStatus(new Path(dstUri.toString + "@g*"))
               catch { case _: Exception => null }
    if (gens != null) gens.foreach { st =>
      val nm = st.getPath.toUri.toString
      val idx = nm.lastIndexOf("@g")
      val gen = try nm.substring(idx + 2).toLong catch { case _: Exception => -1L }
      if (best.forall(_._3 < gen)) best = Some((st.getPath.toUri, st.getLen, gen))
    }
    best.map(b => (b._1, b._2))
  }

  private def isFilesystemClosed(e: Throwable): Boolean = {
    // Walk the cause chain — Hadoop sometimes wraps IOExceptions
    var cur: Throwable = e
    while (cur != null) {
      val msg = cur.getMessage
      if (msg != null && msg.contains("Filesystem closed")) return true
      cur = cur.getCause
    }
    false
  }

  /**
   * Delete a path on the target. Returns true if something was deleted, false
   * if the path did not exist. Never throws on "already gone" — idempotent.
   */
  def deleteTarget(dstUri: URI, conf: Configuration, scope: String = ""): Boolean = {
    val fs = FileSystems.get(dstUri, conf, scope)
    val path = new Path(dstUri)
    if (!fs.exists(path)) false
    // recursive=true: HDFS emits ONE delete event for a directory delete,
    // so the mirror must remove the subtree. Accidental-delete protection is
    // HDFS snapshots' job (locked principle), not a shallow-delete guard
    // that would otherwise strand non-empty directories forever.
    else fs.delete(path, /* recursive */ true)
  }

  /** Create a directory on the target. Idempotent. */
  def mkdirsTarget(dstUri: URI, conf: Configuration, scope: String = ""): Boolean = {
    val fs = FileSystems.get(dstUri, conf, scope)
    val path = new Path(dstUri)
    fs.mkdirs(path)
  }

  /**
   * Rename on the target. For file systems that support atomic rename (HDFS)
   * this is metadata-only. For object stores (S3/ABFS/GCS) rename is copy+delete,
   * which Hadoop's FileSystem.rename handles under the hood at some cost.
   */
  def renameTarget(srcUri: URI, dstUri: URI, conf: Configuration, scope: String = ""): Boolean = {
    val srcFs = FileSystems.get(srcUri, conf, scope)
    val dstFs = FileSystems.get(dstUri, conf, scope)
    require(srcFs.getUri == dstFs.getUri,
      s"Cross-filesystem rename not supported: ${srcFs.getUri} -> ${dstFs.getUri}")
    srcFs.rename(new Path(srcUri), new Path(dstUri))
  }

  // ── Internals ────────────────────────────────────────────────────────────

  private def transfer(in: InputStream, out: FSDataOutputStream): Long = {
    val buf = new Array[Byte](BufferSize)
    var total = 0L
    var n = in.read(buf)
    while (n >= 0) {
      out.write(buf, 0, n)
      total += n
      n = in.read(buf)
    }
    total
  }

  private def safeClose(c: AutoCloseable): Unit = {
    if (c != null) try c.close() catch { case _: Throwable => /* swallow */ }
  }

  private def bytesToHex(bytes: Array[Byte]): String = {
    val sb = new StringBuilder(bytes.length * 2)
    var i = 0
    while (i < bytes.length) {
      val b = bytes(i) & 0xff
      if (b < 0x10) sb.append('0')
      sb.append(Integer.toHexString(b))
      i += 1
    }
    sb.toString
  }
}
