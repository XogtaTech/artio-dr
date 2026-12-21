// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}

import java.nio.file.{Files, Path}

/**
 * Pentest 2026-12-21, E-3: a source path never reaches the target outside
 * the target base, and the target base itself is never deleted, overwritten,
 * renamed or re-stamped. The same vectors as the Go daemon's traversal_test.go.
 */
class TargetPathTraversalTest {

  private val traversal = Seq(
    "/warehouse/../../etc/passwd",
    "/..",
    "/../etc/passwd",
    "/warehouse/./x",
    "/warehouse//x",
    "/warehouse/x/",
    "/warehouse/%2e%2e/%2e%2e/etc/passwd",
    "/warehouse/%2E%2E/x",
    "/warehouse/%2e%2e%2f%2e%2e%2fetc%2fpasswd",
    "/warehouse/a%2fb",
    "/warehouse/%252e%252e/%252e%252e/etc",
    "/warehouse/%25%32%65/x",
    "/warehouse/..\\..\\etc",
    "/warehouse/a%5c..",
    "/warehouse/a\u0000b",
    "hdfs://primary-nn:8020/warehouse/../../etc/passwd",
    "hdfs://primary-nn:8020/../etc",
    // Not this primary: refused, never authority-stripped.
    "hdfs://other-nn:8020/warehouse/x",
    "hdfs://user@primary-nn:8020/warehouse/x",
    "hdfs://primary-nn:8020-evil/warehouse/x",
    "hdfs://primary-nn:80201/warehouse/x",
    "s3a://bucket/warehouse/x",
    "warehouse/relative")

  @Test
  def resolveRefusesEveryTraversalSpelling(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "hdfs://dr-nn:8020/mirror")
    traversal.foreach { bad =>
      assertThatThrownBy(() => r.resolve(bad)).isInstanceOf(classOf[IllegalArgumentException])
    }
  }

  @Test
  def resolveNeverAnswersTheTargetRoot(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "hdfs://dr-nn:8020/mirror")
    Seq("/", "hdfs://primary-nn:8020", "hdfs://primary-nn:8020/").foreach { root =>
      assertThatThrownBy(() => r.resolve(root)).isInstanceOf(classOf[IllegalArgumentException])
    }
  }

  @Test
  def prefixIsStrippedOnlyAtASegmentBoundary(): Unit = {
    val r = TargetPathResolver("hdfs://nn:8020/warehouse", "s3a://b/m")
    assertThat(r.resolve("hdfs://nn:8020/warehouse/t/a")).isEqualTo("s3a://b/m/t/a")
    assertThat(r.resolve("/warehouse/t/a")).isEqualTo("s3a://b/m/t/a")
    Seq("hdfs://nn:8020/warehouse-evil/a", "/warehouse-evil/a", "/other/a").foreach { outside =>
      assertThatThrownBy(() => r.resolve(outside)).isInstanceOf(classOf[IllegalArgumentException])
    }
  }

  @Test
  def ordinaryNamesStillResolve(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "s3a://b/m")
    Map(
      "/warehouse/..hidden" -> "s3a://b/m/warehouse/..hidden",
      "/warehouse/x%41" -> "s3a://b/m/warehouse/x%41",
      "/warehouse/100%" -> "s3a://b/m/warehouse/100%",
      "/warehouse/a...b" -> "s3a://b/m/warehouse/a...b",
      "HDFS://PRIMARY-NN:8020/warehouse/a".replace("HDFS", "hdfs") -> "s3a://b/m/warehouse/a"
    ).foreach { case (src, want) => assertThat(r.resolve(src)).isEqualTo(want) }
  }

  @Test
  def uncleanConfigurationIsRefused(): Unit = {
    assertThatThrownBy(() => TargetPathResolver("hdfs://nn:8020/w/..", "s3a://b/m"))
      .isInstanceOf(classOf[IllegalArgumentException])
    assertThatThrownBy(() => TargetPathResolver("hdfs://nn:8020", "s3a://b/m/../x"))
      .isInstanceOf(classOf[IllegalArgumentException])
  }
}

/** The same, end to end through the sink against the local filesystem. */
class FileSystemSinkTraversalTest {

  private var base: Path = _
  private var srcRoot: Path = _
  private var dstRoot: Path = _
  private var victim: Path = _
  private var sink: HdfsCopySink = _

  @BeforeEach
  def setUp(): Unit = {
    base = Files.createTempDirectory("artio-dr-traversal-")
    srcRoot = Files.createDirectories(base.resolve("src"))
    dstRoot = Files.createDirectories(base.resolve("dst/mirror"))
    victim = base.resolve("victim.txt")
    Files.write(victim, "outside the target".getBytes)
    Files.write(Files.createDirectories(dstRoot.resolve("warehouse")).resolve("keep.parq"), Array[Byte](1))
    sink = new HdfsCopySink("t", TargetPathResolver("file:" + srcRoot, "file:" + dstRoot), Map.empty)
  }

  @AfterEach
  def tearDown(): Unit = {
    Files.walk(base).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
  }

  private def task(op: CopyTask.Op, src: String, dst: String): CopyTask =
    new CopyTask(1L, op, src, dst, -1L, java.util.Collections.emptyList[String](), "db.t", "db", "t", null)

  @Test
  def deleteCannotReachOutsideTheTarget(): Unit = {
    val result = sink.execute(task(CopyTask.Op.DELETE, "file:" + srcRoot + "/warehouse/../../../victim.txt", null))
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
    assertThat(Files.exists(victim)).isTrue
  }

  @Test
  def deleteCannotRemoveTheTargetRoot(): Unit = {
    Seq("file:" + srcRoot, "file:" + srcRoot + "/").foreach { root =>
      val result = sink.execute(task(CopyTask.Op.DELETE, root, null))
      assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
      assertThat(Files.exists(dstRoot.resolve("warehouse/keep.parq"))).isTrue
    }
  }

  @Test
  def renameCannotMoveOutsideTheTarget(): Unit = {
    val result = sink.execute(task(CopyTask.Op.RENAME,
      "file:" + srcRoot + "/warehouse/keep.parq", "file:" + srcRoot + "/warehouse/../../../moved.parq"))
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
    assertThat(Files.exists(dstRoot.resolve("warehouse/keep.parq"))).isTrue
    assertThat(Files.exists(base.resolve("moved.parq"))).isFalse
  }
}
