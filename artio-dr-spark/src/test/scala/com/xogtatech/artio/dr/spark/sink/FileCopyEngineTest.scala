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
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}

import java.net.URI
import java.nio.file.{Files, Path}
import java.security.MessageDigest

/**
 * Integration test for [[FileCopyEngine]] using the local filesystem
 * (`file://`). Since Hadoop's local filesystem implementation is identical
 * in shape to HDFS from the FileSystem API's perspective, this exercises the
 * real stream-copy + checksum code path without needing a MiniDFSCluster.
 */
class FileCopyEngineTest {

  private var srcDir: Path = _
  private var dstDir: Path = _

  @BeforeEach
  def setUp(): Unit = {
    srcDir = Files.createTempDirectory("artio-dr-src-")
    dstDir = Files.createTempDirectory("artio-dr-dst-")
  }

  @AfterEach
  def tearDown(): Unit = {
    deleteRecursively(srcDir)
    deleteRecursively(dstDir)
  }

  @Test
  def copiesFileContentAndComputesSha256(): Unit = {
    val payload = ("Artio DR — near-real-time Hadoop sync. " * 1024).getBytes
    val srcFile = srcDir.resolve("source.bin")
    val dstFile = dstDir.resolve("target.bin")
    Files.write(srcFile, payload)

    val conf = new Configuration()
    val result = FileCopyEngine.copyWithChecksum(
      new URI(srcFile.toUri.toString),
      new URI(dstFile.toUri.toString),
      conf)

    // Bytes transferred matches source size
    assertThat(result.bytesTransferred).isEqualTo(payload.length.toLong)

    // Destination exists and matches source byte-for-byte
    assertThat(Files.exists(dstFile)).isTrue
    assertThat(Files.readAllBytes(dstFile)).isEqualTo(payload)

    // SHA-256 matches externally-computed digest of same source
    val expected = bytesToHex(MessageDigest.getInstance("SHA-256").digest(payload))
    assertThat(result.sha256Hex).isEqualTo(expected)
  }

  @Test
  def overwritesDestinationOnRepeatedCopy(): Unit = {
    val srcFile = srcDir.resolve("source.bin")
    val dstFile = dstDir.resolve("target.bin")
    val v1 = "version-1".getBytes
    val v2 = "version-2-longer".getBytes

    val conf = new Configuration()

    Files.write(srcFile, v1)
    FileCopyEngine.copyWithChecksum(new URI(srcFile.toUri.toString),
      new URI(dstFile.toUri.toString), conf)
    assertThat(Files.readAllBytes(dstFile)).isEqualTo(v1)

    Files.write(srcFile, v2)
    FileCopyEngine.copyWithChecksum(new URI(srcFile.toUri.toString),
      new URI(dstFile.toUri.toString), conf)
    assertThat(Files.readAllBytes(dstFile)).isEqualTo(v2)
  }

  @Test
  def createsParentDirectoriesOnTarget(): Unit = {
    val src = srcDir.resolve("s.bin")
    val dst = dstDir.resolve("nested").resolve("deep").resolve("t.bin")
    Files.write(src, Array[Byte](1, 2, 3, 4))

    FileCopyEngine.copyWithChecksum(
      new URI(src.toUri.toString), new URI(dst.toUri.toString), new Configuration())

    assertThat(Files.exists(dst)).isTrue
    assertThat(Files.readAllBytes(dst)).isEqualTo(Array[Byte](1, 2, 3, 4))
  }

  @Test
  def deleteTargetIsIdempotent(): Unit = {
    val conf = new Configuration()
    val dst = dstDir.resolve("doesnt-exist.bin")

    // First delete: false (was never there)
    assertThat(FileCopyEngine.deleteTarget(new URI(dst.toUri.toString), conf)).isFalse

    // Now create and delete again
    Files.write(dst, Array[Byte](9, 9))
    assertThat(FileCopyEngine.deleteTarget(new URI(dst.toUri.toString), conf)).isTrue

    // Delete again — idempotent
    assertThat(FileCopyEngine.deleteTarget(new URI(dst.toUri.toString), conf)).isFalse
  }

  @Test
  def mkdirsOnTargetIsIdempotent(): Unit = {
    val conf = new Configuration()
    val dir  = dstDir.resolve("new").resolve("nested").resolve("dir")

    assertThat(FileCopyEngine.mkdirsTarget(new URI(dir.toUri.toString), conf)).isTrue
    // Second call — directory already exists, still returns true (mkdirs is idempotent)
    assertThat(FileCopyEngine.mkdirsTarget(new URI(dir.toUri.toString), conf)).isTrue
    assertThat(Files.isDirectory(dir)).isTrue
  }

  // ── helpers ──────────────────────────────────────────────────────────────

  private def deleteRecursively(p: Path): Unit = {
    if (Files.exists(p)) {
      Files.walk(p)
        .sorted(java.util.Comparator.reverseOrder[Path]())
        .forEach(f => Files.deleteIfExists(f))
    }
  }

  private def bytesToHex(bytes: Array[Byte]): String = {
    val sb = new StringBuilder
    bytes.foreach { b =>
      val i = b & 0xff
      if (i < 0x10) sb.append('0')
      sb.append(Integer.toHexString(i))
    }
    sb.toString
  }
}
