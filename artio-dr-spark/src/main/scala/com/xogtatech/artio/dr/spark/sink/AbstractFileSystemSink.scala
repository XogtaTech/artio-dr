// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask, WormJournalChain}
import com.xogtatech.artio.dr.spark.SparkCopySink
import org.apache.hadoop.conf.Configuration
import org.slf4j.LoggerFactory

import java.net.URI
import java.time.Instant

/**
 * Shared skeleton for every FileSystem-backed sink.
 *
 * Subclasses override only [[kind]] and provide their [[TargetPathResolver]].
 * Everything else — COPY / DELETE / MKDIR / RENAME dispatch, error reporting,
 * completion construction — is common.
 *
 * @param name        operator-visible name for logs and metrics
 * @param resolver    converts source HDFS path to sink-specific target URI
 * @param hadoopProps extra Hadoop conf properties (e.g. S3 region, endpoint,
 *                    auth keys) applied to each executor's Configuration
 */
abstract class AbstractFileSystemSink(
    override val name: String,
    resolver:          TargetPathResolver,
    hadoopProps:       Map[String, String]) extends SparkCopySink {

  @transient private lazy val log = LoggerFactory.getLogger(getClass)

  /**
   * Builds the executor-local Hadoop Configuration. Lazy so each executor
   * constructs its own; @transient so the base config isn't serialized from
   * the driver (it already is at this point but we avoid carrying stale state).
   */
  @transient private lazy val conf: Configuration = {
    val c = new Configuration()
    // The journal key is Artio's own secret, not a Hadoop property: it stays
    // out of the Configuration every connector (and its logging) can read.
    hadoopProps.foreach { case (k, v) => if (k != AbstractFileSystemSink.JournalKeyProp) c.set(k, v) }
    // HTTPS_PROXY/NO_PROXY onto this executor's JVM (ABFS) and the s3a and
    // gcs connectors' own options, where the sink has not set them.
    HadoopProxy.configure(c)
    c
  }

  /** The executor-local Configuration, for subclass checks. */
  protected def hadoopConf: Configuration = conf

  /**
   * Called before every file copy (COPY, the RENAME fallback copy, WORM COPY)
   * with the source and resolved target. Throwing fails that one task; the
   * exception's simple name leads the completion's error message.
   */
  protected def beforeCopy(src: URI, target: URI): Unit = ()

  /**
   * Write mode. OVERWRITE (default) mutates the target in place — correct
   * for HDFS DR and non-immutable object stores. WORM never overwrites,
   * renames, or deletes: changed files land at generation-suffixed keys and
   * every logical operation is recorded in an append-only JSONL journal —
   * required for ransomware-protected targets (S3 Object Lock, Azure
   * immutable blob policies) where the store rejects in-place mutation.
   */
  private val wormMode: Boolean =
    hadoopProps.getOrElse("artio.dr.sink.writeMode", "OVERWRITE")
      .trim.equalsIgnoreCase("WORM")

  /**
   * The key of the journal's HMAC chain (see [[WormJournalChain]]), from
   * `hadoop.artio.dr.sink.wormJournalHmacKey` — written in the YAML as a
   * `vault:<path>#<field>` placeholder the daemon resolves at startup, never
   * inline. Required in WORM mode, at least 32
   * bytes, and never the same value as any other setting of the sink: the
   * credentials that write the journal must not also be able to re-sign it.
   */
  private val wormJournalKey: Array[Byte] = {
    val raw = hadoopProps.getOrElse(AbstractFileSystemSink.JournalKeyProp, "")
    if (wormMode) {
      val bytes = raw.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      try WormJournalChain.validateKey(bytes)
      catch {
        case e: IllegalArgumentException =>
          throw new IllegalArgumentException(s"Sink '$name' is in WORM mode: ${e.getMessage}")
      }
      if (hadoopProps.exists { case (k, v) => k != AbstractFileSystemSink.JournalKeyProp && v == raw }) {
        throw new IllegalArgumentException(s"Sink '$name': the WORM journal key " +
          s"${AbstractFileSystemSink.JournalKeyProp} has the same value as another setting of " +
          "this sink; it must be a separate secret, or whoever holds the storage credentials " +
          "can also re-sign the journal")
      }
      bytes
    } else Array.emptyByteArray
  }

  /** Journal directory (required in WORM mode), e.g. s3a://dr-bucket/_artio_worm_journal */
  private val wormJournalDir: String =
    hadoopProps.getOrElse("artio.dr.sink.wormJournalDir", "")

  /**
   * Reseed dedupe: skip a WORM copy when the latest existing generation has
   * the same length as the source. OFF by default (length equality is a
   * heuristic); operators enable it for the duration of a planned WORM
   * rescue/reseed, then disable.
   */
  private val wormSkipUnchangedSameLength: Boolean =
    hadoopProps.getOrElse("artio.dr.sink.wormReseedSkipSameLength", "false")
      .trim.equalsIgnoreCase("true")

  /**
   * FileSystem cache scope. Sinks are conf-distinct (per-sink SSE-KMS keys,
   * client-provided keys), so each sink gets its own FileSystem instances —
   * see FileSystems.get(uri, conf, scope).
   */
  private def fsScope: String = name

  @transient private lazy val wormJournal =
    new java.util.concurrent.ConcurrentLinkedQueue[String]()

  private def journal(op: String, task: CopyTask, physical: String,
                      bytes: Long, sha256: String): Unit = {
    val sb = new StringBuilder(256)
    val logicalPath = if (task.getSrcPath != null) task.getSrcPath else task.getDstPath
    sb.append("{\"op\":\"").append(op)
      .append("\",\"txId\":").append(task.getTxId)
      .append(",\"logical\":\"").append(esc(logicalPath))
      .append("\"")
    if (task.getDstPath != null)
      sb.append(",\"logicalDst\":\"").append(esc(task.getDstPath)).append("\"")
    if (physical != null)
      sb.append(",\"physical\":\"").append(esc(physical)).append("\"")
    if (bytes >= 0) sb.append(",\"bytes\":").append(bytes)
    if (sha256 != null) sb.append(",\"sha256\":\"").append(sha256).append("\"")
    sb.append(",\"ts\":").append(System.currentTimeMillis()).append("}")
    wormJournal.add(sb.toString)
  }

  private def esc(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"")

  override def flushPartition(): Unit = {
    if (!wormMode || wormJournal.isEmpty) return
    require(wormJournalDir.nonEmpty,
      s"Sink '$name' is in WORM mode but artio.dr.sink.wormJournalDir is not set")
    val objectName = s"${System.currentTimeMillis()}-${java.util.UUID.randomUUID()}.jsonl"
    val fileName = s"$wormJournalDir/$objectName"
    val uri = URI.create(fileName)
    val fs = FileSystems.get(uri, conf, fsScope)
    // create(overwrite=false): the journal object itself is write-once —
    // a UUID name makes collision impossible, and immutable stores accept it.
    //
    // Each line is chained with HMAC-SHA256 under the sink's journal key and
    // the object ends with a seal that counts the entries (WormJournalChain):
    // an edited, removed, reordered or cut-off line fails verification, and
    // nobody without the key can recompute the chain. The chain makes
    // tampering evident; only the store's immutability policy prevents a
    // whole journal object from being deleted.
    val entries = new java.util.ArrayList[String]()
    var e = wormJournal.poll()
    while (e != null) { entries.add(e); e = wormJournal.poll() }
    val body = WormJournalChain.seal(objectName, entries, wormJournalKey)
    val out = fs.create(new org.apache.hadoop.fs.Path(uri), false)
    try out.write(body.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    finally out.close()
    log.info(s"[$name] WORM journal flushed: $fileName")
  }

  /**
   * True only when the source path is verifiably absent. Any error while
   * checking returns false, so an unverifiable absence stays a failure — the
   * safe direction, since a false "gone" would silently drop a real copy.
   */
  private def sourceConfirmedGone(srcPath: String): Boolean =
    try {
      val uri = URI.create(srcPath)
      !FileSystems.get(uri, conf, fsScope).exists(new org.apache.hadoop.fs.Path(uri))
    } catch {
      case t: Throwable =>
        log.warn(s"[${name}] could not confirm whether $srcPath still exists", t)
        false
    }

  override def execute(task: CopyTask): CopyCompletion = {
    val srcPath = task.getSrcPath
    val dstPath = task.getDstPath

    try {
      if (wormMode) return executeWorm(task)
      task.getOp match {
        case CopyTask.Op.COPY =>
          val target = resolver.resolve(srcPath)
          beforeCopy(URI.create(srcPath), URI.create(target))
          val r = FileCopyEngine.copyWithChecksum(
            URI.create(srcPath), URI.create(target), conf, fsScope)
          ok(task, target, r.bytesTransferred, r.sha256Hex)

        case CopyTask.Op.DELETE =>
          // DELETE on target — source path is the HDFS path that was deleted on primary;
          // we rewrite it to the target path and delete there.
          val target = resolver.resolve(srcPath)
          FileCopyEngine.deleteTarget(URI.create(target), conf, fsScope)
          ok(task, target, 0L, null)

        case CopyTask.Op.MKDIR =>
          // MKDIR uses dstPath from the task (set by TaskWriter for directory-CREATE events)
          val referencePath = if (dstPath != null) dstPath else srcPath
          val target = resolver.resolveAllowingRoot(referencePath)
          FileCopyEngine.mkdirsTarget(URI.create(target), conf, fsScope)
          ok(task, target, 0L, null)

        case CopyTask.Op.RENAME =>
          // RENAME: task has srcPath (old name) and dstPath (new name); rewrite both.
          val fromTarget = resolver.resolve(srcPath)
          val toTarget   = resolver.resolve(dstPath)
          val renamed = FileCopyEngine.renameTarget(
            URI.create(fromTarget), URI.create(toTarget), conf, fsScope)
          if (renamed) ok(task, toTarget, 0L, null)
          else {
            // Idempotency: after an HA failover or at-least-once redelivery,
            // the rename may already have been applied — src gone, dst
            // present. Treat that exact state as success, everything else
            // as failure.
            val dstFsUri = URI.create(toTarget)
            val srcFsUri = URI.create(fromTarget)
            val alreadyApplied =
              !FileSystems.get(srcFsUri, conf, fsScope).exists(new org.apache.hadoop.fs.Path(srcFsUri)) &&
              FileSystems.get(dstFsUri, conf, fsScope).exists(new org.apache.hadoop.fs.Path(dstFsUri))
            if (alreadyApplied) ok(task, toTarget, 0L, null)
            else if (!sourceConfirmedGone(dstPath)) {
              // Replay of a file created during an outage: `dfs -put` streams
              // through a ._COPYING_ staging name, so the replayed stream is
              // CLOSE(_COPYING_) followed by RENAME(_COPYING_ -> final). The
              // staging name never existed on DR — nothing to move, nothing
              // already applied — but the rename already happened UPSTREAM,
              // so the primary holds the content at the DESTINATION.
              // Converge by copying it, exactly as the Go sink's fallback
              // does; a dst that the primary confirms gone (deleted inside
              // the same window) is a skip for the same convergent reason.
              val target = resolver.resolve(dstPath)
              log.info(s"[$name] RENAME had nothing to move on DR — copying primary destination $dstPath")
              beforeCopy(URI.create(dstPath), URI.create(target))
              val r = FileCopyEngine.copyWithChecksum(
                URI.create(dstPath), URI.create(target), conf, fsScope)
              ok(task, target, r.bytesTransferred, r.sha256Hex)
            }
            else failed(task, toTarget, "rename returned false")
          }

        case CopyTask.Op.SET_ATTRS =>
          // Re-stamp current source attributes onto the target path.
          val target = resolver.resolve(srcPath)
          FileCopyEngine.setAttrsTarget(URI.create(srcPath), URI.create(target), conf, fsScope)
          ok(task, target, 0L, null)

        case CopyTask.Op.SUBTREE_SYNC =>
          // Expanded on the control plane; defensively no-op here.
          ok(task, resolver.resolveAllowingRoot(srcPath), 0L, null)
      }
    } catch {
      // A COPY whose source no longer exists is convergent, not a failure: the
      // file is gone on the primary, so DR not having it is the correct end
      // state. The control plane collapses create-then-delete pairs within a
      // batch, but a delete landing after the window closes still arrives here.
      // Reporting FAILED would mark the batch failed and, since metadata replay
      // is gated on the batch, block unrelated metadata for the whole group.
      //
      // The absence is CONFIRMED against the source rather than inferred from
      // the exception type: a FileNotFoundException can also come from the
      // target side or a missing parent, and silently passing those would hide
      // real breakage. Only a source that is genuinely gone is a pass.
      case fnf: java.io.FileNotFoundException if task.getOp == CopyTask.Op.COPY &&
            sourceConfirmedGone(srcPath) =>
        log.info(s"[${name}] source confirmed gone, counting COPY as a pass: $srcPath")
        skipped(task, resolver.resolve(srcPath), "source no longer exists on primary")

      case t: Throwable =>
        log.warn(s"[${name}] execute failed for $task", t)
        failed(task, null, s"${t.getClass.getSimpleName}: ${t.getMessage}")
    }
  }

  /**
   * WORM-mode execution. The store is never mutated in place:
   *
   *   COPY      → write-once to the resolved path, or to <path>@g<txId> when
   *               the path already holds an earlier generation; journal the
   *               logical→physical mapping.
   *   DELETE    → journal tombstone only. The data object stays (that is the
   *               point of ransomware protection); restore tooling hides
   *               logical paths whose latest journal entry is a tombstone.
   *   RENAME    → journal rename record only.
   *   SET_ATTRS → journal record only (object stores don't carry POSIX attrs).
   *   MKDIR     → no-op (object stores are prefix-based).
   *
   * Restore = replay journals in txId order, materializing the latest
   * generation per logical path and applying tombstones/renames.
   */
  private def executeWorm(task: CopyTask): CopyCompletion = {
    task.getOp match {
      case CopyTask.Op.COPY =>
        val logicalTarget = resolver.resolve(task.getSrcPath)
        // Reseed dedupe: a WORM rescue (seed replay) re-dispatches COPY for
        // every file, changed or not. Without this check every unchanged
        // file would gain a duplicate generation — a full dataset of waste.
        // Length equality vs the latest existing generation is a heuristic;
        // enable only during planned reseeds. Same-length-different-content
        // is caught by the journal digest from the ORIGINAL copy at restore.
        if (wormSkipUnchangedSameLength) {
          val srcLen = FileCopyEngine.sourceLength(URI.create(task.getSrcPath), conf, fsScope)
          val latest = FileCopyEngine.wormLatestGeneration(URI.create(logicalTarget), conf, fsScope)
          if (srcLen >= 0 && latest.exists(_._2 == srcLen)) {
            return ok(task, latest.get._1.toString, 0L, null)   // no copy, no journal entry
          }
        }
        beforeCopy(URI.create(task.getSrcPath), URI.create(logicalTarget))
        val (physical, r) = FileCopyEngine.copyWorm(
          URI.create(task.getSrcPath), URI.create(logicalTarget),
          task.getTxId, conf, fsScope)
        journal("COPY", task, physical.toString, r.bytesTransferred, r.sha256Hex)
        ok(task, physical.toString, r.bytesTransferred, r.sha256Hex)

      // Resolved before journaling: a refused path leaves no journal entry.
      case CopyTask.Op.DELETE =>
        val target = resolver.resolve(task.getSrcPath)
        journal("DELETE", task, null, -1L, null)
        ok(task, target, 0L, null)

      case CopyTask.Op.RENAME =>
        resolver.resolve(task.getSrcPath)
        val target = resolver.resolve(task.getDstPath)
        journal("RENAME", task, null, -1L, null)
        ok(task, target, 0L, null)

      case CopyTask.Op.SET_ATTRS =>
        val target = resolver.resolve(task.getSrcPath)
        journal("SET_ATTRS", task, null, -1L, null)
        ok(task, target, 0L, null)

      case CopyTask.Op.MKDIR =>
        // Object stores don't need directories, but downstream consumers
        // (partition discovery, staging markers) may. Journal the MKDIR so
        // WormRestoreTool materializes empty directories on restore.
        val ref = if (task.getDstPath != null) task.getDstPath else task.getSrcPath
        val target = resolver.resolve(ref)
        journal("MKDIR", task, null, -1L, null)
        ok(task, target, 0L, null)

      case CopyTask.Op.SUBTREE_SYNC =>
        // Control-plane expansion should have replaced these before dispatch;
        // defensively no-op rather than fail the batch.
        ok(task, resolver.resolveAllowingRoot(task.getSrcPath), 0L, null)
    }
  }

  def close(): Unit = {
    // No-op — FileSystem handles are cached by Hadoop's internal cache and
    // shared across executor tasks. Letting the JVM close them on shutdown
    // is the standard pattern in Spark jobs.
  }

  // ── Result builders ──────────────────────────────────────────────────────

  protected def ok(task: CopyTask, target: String, bytes: Long, sha: String): CopyCompletion =
    new CopyCompletion(
      task.getTxId,
      CopyCompletion.Status.OK,
      kind, target, bytes, sha, null, Instant.now())

  protected def skipped(task: CopyTask, target: String, reason: String): CopyCompletion =
    new CopyCompletion(
      task.getTxId,
      CopyCompletion.Status.SKIPPED,
      kind, target, 0L, null, reason, Instant.now())

  protected def failed(task: CopyTask, target: String, error: String): CopyCompletion =
    new CopyCompletion(
      task.getTxId,
      CopyCompletion.Status.FAILED,
      kind, target, 0L, null, error, Instant.now())
}

object AbstractFileSystemSink {
  /** The sink option (after the `hadoop.` prefix is dropped) that holds the journal key. */
  val JournalKeyProp = "artio.dr.sink.wormJournalHmacKey"
}
