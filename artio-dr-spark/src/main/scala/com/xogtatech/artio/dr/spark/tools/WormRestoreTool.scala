// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.tools

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.slf4j.LoggerFactory

import java.net.URI
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Restore tool for WORM-mode sinks.
 *
 * A WORM sink never mutates the object store: file content lands at
 * write-once keys (`<path>` or `<path>@g<txId>`) and every logical
 * operation is a JSONL journal entry. This tool replays the journals to
 * reconstruct the logical namespace at any point in txId history and either
 * prints the mapping (plan) or copies the content into a live namespace
 * (materialize).
 *
 * == Point-in-time recovery ==
 *
 * `--as-of-txid N` ignores all journal entries with txId > N. This is the
 * ransomware recovery feature: if an attacker with primary-cluster access
 * caused mass deletes/overwrites that replicated as tombstones and new
 * generations, restore to the last known-good txId — the immutable store
 * still holds every earlier generation, and the journal tells us which one
 * was current at that txId.
 *
 * == Replay semantics ==
 *
 * Entries are globally sorted by (txId, ts) and applied to an in-memory
 * namespace:
 *
 *   - COPY      → namespace(logical) = (physical, sha256, bytes, txId)
 *   - DELETE    → remove logical AND all children (directory deletes arrive
 *                 as one event for the directory path)
 *   - RENAME    → remap logical and all children under the prefix
 *   - SET_ATTRS → ignored (no POSIX attrs on object stores)
 *
 * == Usage ==
 *
 * {{{
 * java -cp artio-dr-spark.jar com.xogtatech.artio.dr.spark.tools.WormRestoreTool \
 *   --journal s3a://dr-bucket/_artio_worm_journal \
 *   --mode plan \
 *   [--as-of-txid 123456789]
 *
 * java -cp artio-dr-spark.jar com.xogtatech.artio.dr.spark.tools.WormRestoreTool \
 *   --journal s3a://dr-bucket/_artio_worm_journal \
 *   --mode materialize \
 *   --source-prefix hdfs://primary-nn:8020 \
 *   --restore-root hdfs://recovery-nn:8020/restored \
 *   [--as-of-txid 123456789] [--threads 8] [--no-verify]
 * }}}
 *
 * Materialize verifies each copied file's SHA-256 against the digest
 * recorded in the journal at write time — a tamper check independent of the
 * store, disable with --no-verify for speed.
 */
object WormRestoreTool {

  private val log = LoggerFactory.getLogger(getClass)
  private val mapper = new ObjectMapper()

  final case class Entry(op: String, txId: Long, ts: Long,
                         logical: String, logicalDst: String,
                         physical: String, sha256: String, bytes: Long)

  final case class FileState(physical: String, sha256: String, bytes: Long, txId: Long)

  def main(args: Array[String]): Unit = {
    val opts = parseArgs(args)
    val journalDir  = opts.getOrElse("journal", usage("--journal is required"))
    val mode        = opts.getOrElse("mode", "plan")
    val asOfTxId    = opts.get("as-of-txid").map(_.toLong).getOrElse(Long.MaxValue)
    val threads     = opts.get("threads").map(_.toInt).getOrElse(8)
    val verify      = !opts.contains("no-verify")

    val conf = new Configuration()
    // The restore reads the journal and objects from the store: the same
    // HTTPS_PROXY/NO_PROXY mapping as the copy sinks (a malformed value stops it).
    com.xogtatech.artio.dr.spark.sink.HadoopProxy.configure(conf)
    val entries = readJournals(URI.create(journalDir), conf)
    log.info(s"Read ${entries.size} journal entries from $journalDir")

    val namespace = replay(entries, asOfTxId)
    log.info(s"Namespace at txId<=$asOfTxId: ${namespace.files.size} live files, " +
             s"${namespace.dirs.size} journaled directories")

    mode match {
      case "plan" =>
        // TSV to stdout: logical, physical, sha256, bytes, txId
        println("logical\tphysical\tsha256\tbytes\ttxId")
        namespace.files.toSeq.sortBy(_._1).foreach { case (logical, st) =>
          println(s"$logical\t${st.physical}\t${st.sha256}\t${st.bytes}\t${st.txId}")
        }
        namespace.dirs.foreach { d => println(s"$d\t(directory)\t\t\t") }

      case "materialize" =>
        val sourcePrefix = opts.getOrElse("source-prefix", usage("--source-prefix required for materialize"))
        val restoreRoot  = opts.getOrElse("restore-root",  usage("--restore-root required for materialize"))
        materialize(namespace, sourcePrefix, restoreRoot, conf, threads, verify)

      case other => usage(s"Unknown mode '$other' (plan | materialize)")
    }
  }

  // ── Journal reading ─────────────────────────────────────────────────────

  def readJournals(journalDir: URI, conf: Configuration): Seq[Entry] = {
    val fs = FileSystem.get(journalDir, conf)
    val dir = new Path(journalDir)
    if (!fs.exists(dir)) usage(s"Journal dir does not exist: $journalDir")

    val files = fs.listStatus(dir).filter(s => s.isFile && s.getPath.getName.endsWith(".jsonl"))
    val out = mutable.ArrayBuffer.empty[Entry]
    files.foreach { st =>
      val objectName = st.getPath.getName
      val md = java.security.MessageDigest.getInstance("SHA-256")
      var expectedChain = objectName
      var chainBroken = false
      val in = fs.open(st.getPath)
      try {
        scala.io.Source.fromInputStream(in, "UTF-8").getLines().foreach { line =>
          val t = line.trim
          if (t.nonEmpty) {
            try {
              // Verify the hash chain: chain_n = sha256(chain_{n-1} + entryWithoutChainField)
              val chainIdx = t.lastIndexOf(",\"chain\":\"")
              if (chainIdx > 0 && !chainBroken) {
                val entryPart  = t.substring(0, chainIdx) + "}"
                val storedChain = t.substring(chainIdx + 10, t.length - 2)
                md.reset()
                md.update(expectedChain.getBytes("UTF-8"))
                md.update(entryPart.getBytes("UTF-8"))
                val computed = md.digest().map("%02x".format(_)).mkString
                if (computed != storedChain) {
                  chainBroken = true
                  log.error(s"JOURNAL CHAIN BROKEN in $objectName — entries in this object " +
                            s"after this point may be tampered, removed, or reordered. " +
                            s"Treat this restore with suspicion and investigate the object.")
                }
                expectedChain = storedChain
              }
              out += parseEntry(t)
            } catch { case e: Exception =>
              log.warn(s"Skipping unparseable journal line in ${st.getPath}: ${e.getMessage}") }
          }
        }
      } finally in.close()
    }
    out.sortBy(e => (e.txId, e.ts))
  }

  private def parseEntry(line: String): Entry = {
    val m = mapper.readValue(line, classOf[java.util.Map[String, Object]])
    def s(k: String): String = Option(m.get(k)).map(_.toString).orNull
    def l(k: String, dflt: Long): Long = Option(m.get(k)).map(_.toString.toLong).getOrElse(dflt)
    Entry(
      op         = s("op"),
      txId       = l("txId", -1L),
      ts         = l("ts", 0L),
      logical    = s("logical"),
      logicalDst = s("logicalDst"),
      physical   = s("physical"),
      sha256     = s("sha256"),
      bytes      = l("bytes", -1L))
  }

  // ── Replay ──────────────────────────────────────────────────────────────

  /** Replay result: live files plus live (possibly empty) directories. */
  final case class Namespace(files: mutable.TreeMap[String, FileState],
                             dirs: mutable.TreeSet[String])

  def replay(entries: Seq[Entry], asOfTxId: Long): Namespace = {
    val ns   = mutable.TreeMap.empty[String, FileState]
    val dirs = mutable.TreeSet.empty[String]
    entries.iterator.filter(_.txId <= asOfTxId).foreach { e =>
      e.op match {
        case "COPY" =>
          ns(e.logical) = FileState(e.physical, e.sha256, e.bytes, e.txId)

        case "MKDIR" =>
          // Journaled so restore can materialize empty directories that
          // downstream consumers (partition discovery, staging markers)
          // depend on. Directories implied by file paths need no entry.
          dirs += e.logical

        case "DELETE" =>
          ns.remove(e.logical)
          removePrefix(ns, e.logical + "/")
          dirs -= e.logical
          removePrefixDirs(dirs, e.logical + "/")

        case "RENAME" =>
          if (e.logicalDst != null) {
            ns.remove(e.logical).foreach(st => ns(e.logicalDst) = st.copy(txId = e.txId))
            val prefix = e.logical + "/"
            val moved = ns.range(prefix, prefix + Char.MaxValue).toList
            moved.foreach { case (k, st) =>
              ns.remove(k)
              ns(e.logicalDst + "/" + k.substring(prefix.length)) = st.copy(txId = e.txId)
            }
            if (dirs.remove(e.logical)) dirs += e.logicalDst
            val movedDirs = dirs.range(prefix, prefix + Char.MaxValue).toList
            movedDirs.foreach { d =>
              dirs -= d
              dirs += e.logicalDst + "/" + d.substring(prefix.length)
            }
          }

        case "SET_ATTRS" => // no-op on object stores
        case other =>
          log.debug(s"Ignoring unknown journal op '$other' at txId=${e.txId}")
      }
    }
    Namespace(ns, dirs)
  }

  private def removePrefixDirs(dirs: mutable.TreeSet[String], prefix: String): Unit = {
    val doomed = dirs.range(prefix, prefix + Char.MaxValue).toList
    doomed.foreach(dirs.remove)
  }

  private def removePrefix(ns: mutable.TreeMap[String, FileState], prefix: String): Unit = {
    val doomed = ns.range(prefix, prefix + Char.MaxValue).keys.toList
    doomed.foreach(ns.remove)
  }

  // ── Materialize ─────────────────────────────────────────────────────────

  private def materialize(namespace: Namespace,
                          sourcePrefix: String, restoreRoot: String,
                          conf: Configuration, threads: Int, verify: Boolean): Unit = {
    // Materialize journaled (possibly empty) directories first — cheap
    // metadata ops, and file copies then land inside existing structure.
    namespace.dirs.foreach { d =>
      val relative = if (d.startsWith(sourcePrefix)) d.substring(sourcePrefix.length) else d
      val target = restoreRoot.stripSuffix("/") + "/" + relative.stripPrefix("/")
      try {
        val uri = URI.create(target)
        FileSystem.get(uri, conf).mkdirs(new Path(uri))
      } catch { case t: Throwable => log.warn(s"mkdirs failed for $target: ${t.getMessage}") }
    }
    val pool = Executors.newFixedThreadPool(threads)
    val failures = new java.util.concurrent.atomic.AtomicInteger()
    val done     = new java.util.concurrent.atomic.AtomicInteger()
    val total = namespace.files.size

    try {
      val futures = namespace.files.toSeq.map { case (logical, st) =>
        pool.submit(new Callable[Unit] {
          override def call(): Unit = {
            try {
              val relative =
                if (logical.startsWith(sourcePrefix)) logical.substring(sourcePrefix.length)
                else logical
              val target = restoreRoot.stripSuffix("/") + "/" + relative.stripPrefix("/")
              val r = com.xogtatech.artio.dr.spark.sink.FileCopyEngine.copyWithChecksum(
                URI.create(st.physical), URI.create(target), conf)
              if (verify && st.sha256 != null && r.sha256Hex != st.sha256) {
                failures.incrementAndGet()
                log.error(s"DIGEST MISMATCH restoring $logical: journal=${st.sha256} " +
                          s"actual=${r.sha256Hex}. Physical object ${st.physical} may be " +
                          s"tampered or corrupt — investigate before trusting this restore.")
              }
              val n = done.incrementAndGet()
              if (n % 10000 == 0) log.info(s"Restored $n/$total files")
            } catch {
              case t: Throwable =>
                failures.incrementAndGet()
                log.error(s"Restore failed for $logical <- ${st.physical}", t)
            }
          }
        })
      }
      futures.foreach(_.get())
    } finally {
      pool.shutdown()
      pool.awaitTermination(1, TimeUnit.HOURS)
    }

    val failed = failures.get()
    log.info(s"Materialize complete: ${done.get()} restored, $failed failures")
    if (failed > 0) {
      System.err.println(s"$failed files FAILED to restore or failed digest verification — see log")
      System.exit(1)
    }
  }

  // ── Args ────────────────────────────────────────────────────────────────

  private def parseArgs(args: Array[String]): Map[String, String] = {
    val out = mutable.Map.empty[String, String]
    var i = 0
    while (i < args.length) {
      val a = args(i)
      if (a.startsWith("--")) {
        val key = a.drop(2)
        if (key == "no-verify") { out(key) = "true"; i += 1 }
        else if (i + 1 < args.length) { out(key) = args(i + 1); i += 2 }
        else usage(s"Missing value for $a")
      } else usage(s"Unexpected argument: $a")
    }
    out.toMap
  }

  private def usage(msg: String): Nothing = {
    System.err.println("ERROR: " + msg)
    System.err.println(
      """Usage:
        |  WormRestoreTool --journal <uri> --mode plan [--as-of-txid N]
        |  WormRestoreTool --journal <uri> --mode materialize
        |                  --source-prefix <uri> --restore-root <uri>
        |                  [--as-of-txid N] [--threads 8] [--no-verify]
        |""".stripMargin)
    sys.exit(2)
  }
}
