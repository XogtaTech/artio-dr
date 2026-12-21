// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import com.xogtatech.artio.dr.common.{CopyTask, WormJournalChain}
import com.xogtatech.artio.dr.spark.tools.WormRestoreTool
import org.apache.hadoop.conf.Configuration
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}

import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import scala.collection.JavaConverters._

/**
 * The WORM journal is the only record of deletes and renames on an immutable
 * store. Its chain is keyed (HMAC-SHA256, key from the vault), sealed, and the
 * restore tool refuses anything that does not verify.
 */
class WormJournalKeyTest {

  private val key = ("artio-dr-journal-test-key-" + "0123456789abcdef")
  private var srcRoot: Path = _
  private var dstRoot: Path = _
  private var journalDir: Path = _

  @BeforeEach
  def setUp(): Unit = {
    srcRoot = Files.createTempDirectory("artio-dr-worm-src-")
    dstRoot = Files.createTempDirectory("artio-dr-worm-dst-")
    journalDir = Files.createTempDirectory("artio-dr-worm-journal-")
  }

  @AfterEach
  def tearDown(): Unit = Seq(srcRoot, dstRoot, journalDir).foreach(deleteRecursively)

  private def wormSink(props: Map[String, String]): HdfsCopySink =
    new HdfsCopySink("worm", TargetPathResolver("file:" + srcRoot, "file:" + dstRoot),
      Map("artio.dr.sink.writeMode" -> "WORM",
          "artio.dr.sink.wormJournalDir" -> ("file:" + journalDir)) ++ props)

  private def delete(txId: Long, path: String): CopyTask =
    new CopyTask(txId, CopyTask.Op.DELETE, "file:" + srcRoot + path, null, 0L,
      java.util.Collections.emptyList[String](), null, null, null, null)

  private def journalFiles: Seq[Path] =
    Files.list(journalDir).iterator().asScala.filter(_.toString.endsWith(".jsonl")).toSeq

  private def writeJournal(): Path = {
    val sink = wormSink(Map("artio.dr.sink.wormJournalHmacKey" -> key))
    sink.execute(delete(1L, "/w/a"))
    sink.execute(delete(2L, "/w/b"))
    sink.flushPartition()
    val files = journalFiles
    assertThat(files.size).isEqualTo(1)
    files.head
  }

  private def keyBytes = key.getBytes(StandardCharsets.UTF_8)

  @Test
  def wormSinkRefusesToStartWithoutKey(): Unit = {
    assertThatThrownBy(() => wormSink(Map.empty))
      .isInstanceOf(classOf[IllegalArgumentException])
    assertThatThrownBy(() => wormSink(Map("artio.dr.sink.wormJournalHmacKey" -> "short")))
      .isInstanceOf(classOf[IllegalArgumentException])
  }

  @Test
  def wormSinkRefusesKeyEqualToAStorageCredential(): Unit = {
    assertThatThrownBy(() => wormSink(Map(
        "artio.dr.sink.wormJournalHmacKey" -> key, "fs.s3a.secret.key" -> key)))
      .isInstanceOf(classOf[IllegalArgumentException])
  }

  @Test
  def journalIsKeyedAndSealed(): Unit = {
    val file = writeJournal()
    val body = new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
    assertThat(WormJournalChain.verify(file.getFileName.toString, body, keyBytes).size()).isEqualTo(2)
    assertThat(body).contains("\"op\":\"SEAL\"")
  }

  @Test
  def restoreReadsAVerifiedJournal(): Unit = {
    writeJournal()
    val entries = WormRestoreTool.readJournals(URI.create("file:" + journalDir), new Configuration(), keyBytes)
    assertThat(entries.size).isEqualTo(2)
  }

  @Test
  def restoreRefusesTamperedTruncatedEmptyOrUnkeyed(): Unit = {
    val file = writeJournal()
    val body = new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
    val conf = new Configuration()
    val dir = URI.create("file:" + journalDir)

    // Edited. (Hadoop's local filesystem keeps a .crc beside each file; an
    // attacker who rewrites the journal rewrites or drops that too.)
    tamper(file, body.replace("\"txId\":2", "\"txId\":9").getBytes(StandardCharsets.UTF_8))
    assertThatThrownBy(() => WormRestoreTool.readJournals(dir, conf, keyBytes))
      .isInstanceOf(classOf[WormJournalChain.IntegrityException])

    // Seal cut off.
    val lines = body.split("\n")
    tamper(file, (lines.dropRight(1).mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8))
    assertThatThrownBy(() => WormRestoreTool.readJournals(dir, conf, keyBytes))
      .isInstanceOf(classOf[WormJournalChain.IntegrityException])

    // Empty object.
    tamper(file, Array.emptyByteArray)
    assertThatThrownBy(() => WormRestoreTool.readJournals(dir, conf, keyBytes))
      .isInstanceOf(classOf[WormJournalChain.IntegrityException])

    // Intact, but the wrong key.
    tamper(file, body.getBytes(StandardCharsets.UTF_8))
    assertThatThrownBy(() => WormRestoreTool.readJournals(dir, conf,
        ("some-other-key-" + "0123456789abcdefghij").getBytes(StandardCharsets.UTF_8)))
      .isInstanceOf(classOf[WormJournalChain.IntegrityException])

    // No key at all.
    assertThatThrownBy(() => WormRestoreTool.readJournals(dir, conf, Array.emptyByteArray))
      .isInstanceOf(classOf[IllegalArgumentException])
  }

  @Test
  def restoreRefusesADirectoryWithNoJournals(): Unit = {
    assertThatThrownBy(() => WormRestoreTool.readJournals(
        URI.create("file:" + journalDir), new Configuration(), keyBytes))
      .isInstanceOf(classOf[WormJournalChain.IntegrityException])
  }

  private def tamper(file: Path, bytes: Array[Byte]): Unit = {
    Files.write(file, bytes)
    Files.deleteIfExists(file.resolveSibling("." + file.getFileName + ".crc"))
  }

  private def deleteRecursively(p: Path): Unit = {
    if (p != null && Files.exists(p)) {
      Files.walk(p).sorted(java.util.Comparator.reverseOrder()).forEach(f => Files.delete(f))
    }
  }
}
