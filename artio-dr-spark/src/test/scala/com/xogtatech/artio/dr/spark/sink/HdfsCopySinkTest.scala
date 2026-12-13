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

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}

import java.nio.file.{Files, Path}

/**
 * End-to-end test of [[HdfsCopySink]] using the local filesystem (`file://`).
 *
 * The sink's code path is filesystem-agnostic — it uses Hadoop's FileSystem
 * API throughout. Exercising it with `file://` URIs validates COPY / DELETE /
 * MKDIR / RENAME semantics and the completion record construction without
 * needing a real HDFS cluster.
 *
 * This is the same pattern Hadoop itself uses in MiniDFSCluster-free tests.
 */
class HdfsCopySinkTest {

  private var srcRoot: Path = _
  private var dstRoot: Path = _
  private var sink: HdfsCopySink = _

  @BeforeEach
  def setUp(): Unit = {
    srcRoot = Files.createTempDirectory("artio-dr-sink-src-")
    dstRoot = Files.createTempDirectory("artio-dr-sink-dst-")

    val srcPrefix = "file:" + srcRoot.toString
    val dstBase   = "file:" + dstRoot.toString
    val resolver  = TargetPathResolver(srcPrefix, dstBase)
    sink = new HdfsCopySink("test-sink", resolver, Map.empty)
  }

  @AfterEach
  def tearDown(): Unit = {
    deleteRecursively(srcRoot)
    deleteRecursively(dstRoot)
  }

  @Test
  def copyOpTransfersFileAndReportsOk(): Unit = {
    val srcFile = srcRoot.resolve("warehouse/sales.db/orders/dt=2026-04-16/f.parq")
    Files.createDirectories(srcFile.getParent)
    val payload = "row1\nrow2\nrow3\n".getBytes
    Files.write(srcFile, payload)

    val srcPath = "file:" + srcFile.toString
    val task = new CopyTask(
      100L, CopyTask.Op.COPY,
      srcPath, null,
      payload.length.toLong,
      java.util.Collections.emptyList[String](),
      "sales.orders/dt=2026-04-16", "sales", "orders", "dt=2026-04-16")

    val result = sink.execute(task)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(result.getSinkKind).isEqualTo("HDFS")
    assertThat(result.getBytesTransferred).isEqualTo(payload.length.toLong)
    assertThat(result.getSha256).isNotNull.isNotEmpty

    // Target file exists with correct content at rewritten path
    val dstFile = dstRoot.resolve("warehouse/sales.db/orders/dt=2026-04-16/f.parq")
    assertThat(Files.exists(dstFile)).isTrue
    assertThat(Files.readAllBytes(dstFile)).isEqualTo(payload)
  }

  @Test
  def deleteOpRemovesTargetAndReportsOk(): Unit = {
    val dstFile = dstRoot.resolve("warehouse/db.db/t/old.parq")
    Files.createDirectories(dstFile.getParent)
    Files.write(dstFile, Array[Byte](1, 2, 3))

    val srcPath = "file:" + srcRoot.toString + "/warehouse/db.db/t/old.parq"
    val task = new CopyTask(
      200L, CopyTask.Op.DELETE,
      srcPath, null, -1L,
      java.util.Collections.emptyList[String](),
      "db.t", "db", "t", null)

    val result = sink.execute(task)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(Files.exists(dstFile)).isFalse
  }

  @Test
  def mkdirOpCreatesTargetDirectory(): Unit = {
    val srcPath = "file:" + srcRoot.toString + "/warehouse/db.db/t/part=2026-04-17"
    val task = new CopyTask(
      300L, CopyTask.Op.MKDIR,
      null, srcPath, -1L,
      java.util.Collections.emptyList[String](),
      "db.t/part=2026-04-17", "db", "t", "part=2026-04-17")

    val result = sink.execute(task)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)

    val dstDir = dstRoot.resolve("warehouse/db.db/t/part=2026-04-17")
    assertThat(Files.isDirectory(dstDir)).isTrue
  }

  @Test
  def renameOpRelocatesTargetFile(): Unit = {
    val oldDst = dstRoot.resolve("warehouse/db.db/t/old_name")
    Files.createDirectories(oldDst.getParent)
    Files.write(oldDst, Array[Byte](0x41, 0x42, 0x43))

    val srcOld = "file:" + srcRoot.toString + "/warehouse/db.db/t/old_name"
    val srcNew = "file:" + srcRoot.toString + "/warehouse/db.db/t/new_name"
    val task = new CopyTask(
      400L, CopyTask.Op.RENAME,
      srcOld, srcNew, -1L,
      java.util.Collections.emptyList[String](),
      "db.t", "db", "t", null)

    val result = sink.execute(task)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)

    val newDst = dstRoot.resolve("warehouse/db.db/t/new_name")
    assertThat(Files.exists(newDst)).isTrue
    assertThat(Files.exists(oldDst)).isFalse
  }

  @Test
  def missingSourceFileReportsSkippedWhenAbsenceIsConfirmed(): Unit = {
    val task = new CopyTask(
      500L, CopyTask.Op.COPY,
      "file:" + srcRoot.toString + "/nonexistent/missing.parq", null,
      1024L,
      java.util.Collections.emptyList[String](),
      "x.y", "x", "y", null)

    // A vanished source is convergent, not a failure: the delete that removed
    // it is already behind this event in the stream, and DR not having the
    // file is the correct end state. Absence must be CONFIRMED against the
    // source — which it can be here — before counting as a skip.
    val result = sink.execute(task)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.SKIPPED)
  }

  @Test
  def unverifiableCopyFailureReportsFailedWithoutThrowing(): Unit = {
    // A malformed source URI cannot be confirmed-absent, so it must surface
    // as FAILED rather than being waved through as a vanished file.
    val task = new CopyTask(
      501L, CopyTask.Op.COPY,
      "ht%zz://not-a-uri/missing.parq", null,
      1024L,
      java.util.Collections.emptyList[String](),
      "x.y", "x", "y", null)

    val result = sink.execute(task)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
    assertThat(result.getErrorMessage).isNotNull.isNotEmpty
  }

  // ── encryption-zone guard ────────────────────────────────────────────────

  /** Stands in for HDFS: the source is encrypted, the target zone is `targetKey`. */
  private final class FakeZones(targetKey: Option[String]) extends EncryptionZoneProbe {
    override def sourceEncrypted(src: java.net.URI, conf: org.apache.hadoop.conf.Configuration,
                                 scope: String): Boolean = true
    override def targetZoneKey(target: java.net.URI, conf: org.apache.hadoop.conf.Configuration,
                               scope: String): Option[String] = targetKey
  }

  private def encryptedCopy(sinkUnderTest: HdfsCopySink): (CopyCompletion, Path) = {
    val srcFile = srcRoot.resolve("secure/pii.csv")
    Files.createDirectories(srcFile.getParent)
    Files.write(srcFile, "ssn,1".getBytes)
    val task = new CopyTask(
      600L, CopyTask.Op.COPY, "file:" + srcFile.toString, null, 5L,
      java.util.Collections.emptyList[String](), "secure.pii", "secure", "pii", null)
    (sinkUnderTest.execute(task), dstRoot.resolve("secure/pii.csv"))
  }

  private def sinkWith(zones: EncryptionZoneProbe, allowPlaintext: Boolean = false,
                       hadoop: Map[String, String] = Map.empty): HdfsCopySink =
    new HdfsCopySink("guarded", TargetPathResolver("file:" + srcRoot, "file:" + dstRoot),
      hadoop, allowPlaintext, zones)

  @Test
  def encryptedSourceIsRefusedWhenTheDrZoneIsMissing(): Unit = {
    val (result, target) = encryptedCopy(sinkWith(new FakeZones(None)))
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
    assertThat(com.xogtatech.artio.dr.common.PlaintextCopyRefusedException
      .isRefusal(result.getErrorMessage)).isTrue
    assertThat(result.getErrorMessage).contains("allowPlaintextCopy")
    assertThat(Files.exists(target)).as("nothing may land in plaintext").isFalse
  }

  @Test
  def encryptedSourceIsRefusedWhenTheDrZoneHasTheWrongKey(): Unit = {
    val (result, target) = encryptedCopy(sinkWith(new FakeZones(Some("primary-key")),
      hadoop = Map("artio.dr.sink.expectedEzKey" -> "dr-key")))
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
    assertThat(result.getErrorMessage).contains("dr-key")
    assertThat(Files.exists(target)).isFalse
  }

  @Test
  def encryptedSourceCopiesIntoADrZone(): Unit = {
    val (result, target) = encryptedCopy(sinkWith(new FakeZones(Some("dr-key")),
      hadoop = Map("artio.dr.sink.expectedEzKey" -> "dr-key")))
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(Files.exists(target)).isTrue
  }

  @Test
  def allowPlaintextCopyOptsOut(): Unit = {
    val (result, target) = encryptedCopy(sinkWith(new FakeZones(None), allowPlaintext = true))
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(Files.exists(target)).isTrue
  }

  @Test
  def fromOptionsDefaultsTheGuardOn(): Unit = {
    val base = Map("namenode" -> "hdfs://dr:8020", "sourcePrefix" -> "hdfs://primary:8020")
    assertThat(HdfsCopySink.fromOptions("a", base).allowPlaintextCopy).isFalse
    assertThat(HdfsCopySink.fromOptions("b", base + ("requireEncryption" -> "false")).allowPlaintextCopy).isFalse
    assertThat(HdfsCopySink.fromOptions("c", base + ("allowPlaintextCopy" -> "true")).allowPlaintextCopy).isTrue
  }

  // ── helpers ──────────────────────────────────────────────────────────────

  private def deleteRecursively(p: Path): Unit = {
    if (Files.exists(p)) {
      Files.walk(p)
        .sorted(java.util.Comparator.reverseOrder[Path]())
        .forEach(f => Files.deleteIfExists(f))
    }
  }
}
