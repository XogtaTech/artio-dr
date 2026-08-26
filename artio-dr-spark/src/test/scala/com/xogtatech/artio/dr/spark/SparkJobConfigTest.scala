/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.spark

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

class SparkJobConfigTest {

  private val MinimalYaml =
    """
      |artio:
      |  dr:
      |    primary:
      |      namenode: hdfs://primary-nn:8020
      |      hms:      thrift://primary-hms:9083
      |    hdfs:
      |      workDir: /artio-dr
      |    spark:
      |      windowMs:           1800000
      |      triggerIntervalMs:  5000
      |      maxFilesPerTrigger: 100
      |    sinks:
      |      - name: dr-primary
      |        copy:
      |          kind: HDFS
      |          namenode: hdfs://dr-nn:8020
      |        metadata:
      |          kind: HMS
      |          hms:  thrift://dr-hms:9083
      |      - name: s3-backup
      |        copy:
      |          kind: S3
      |          bucket: artio-backup
      |          prefix: primary-prod/
      |        metadata:
      |          kind: MANIFEST
      |          manifestPrefix: _manifests/
      |""".stripMargin

  @Test
  def parsesSparkSettings(): Unit = {
    val cfg = SparkJobConfig.loadFromYaml(
      new ByteArrayInputStream(MinimalYaml.getBytes(StandardCharsets.UTF_8)))

    assertThat(cfg.primaryNameNode).isEqualTo("hdfs://primary-nn:8020")
    assertThat(cfg.hdfsWorkDir).isEqualTo("/artio-dr")
    assertThat(cfg.windowMs).isEqualTo(1800000L)
    assertThat(cfg.triggerIntervalMs).isEqualTo(5000L)
    assertThat(cfg.maxFilesPerTrigger).isEqualTo(100)
  }

  @Test
  def parsesMultipleSinks(): Unit = {
    val cfg = SparkJobConfig.loadFromYaml(
      new ByteArrayInputStream(MinimalYaml.getBytes(StandardCharsets.UTF_8)))

    assertThat(cfg.sinks.size).isEqualTo(2)
    val s1 = cfg.sinks.head
    assertThat(s1.name).isEqualTo("dr-primary")
    assertThat(s1.kind).isEqualTo("HDFS")
    assertThat(s1.options("namenode")).isEqualTo("hdfs://dr-nn:8020")

    val s2 = cfg.sinks(1)
    assertThat(s2.name).isEqualTo("s3-backup")
    assertThat(s2.kind).isEqualTo("S3")
    assertThat(s2.options("bucket")).isEqualTo("artio-backup")
    assertThat(s2.options("prefix")).isEqualTo("primary-prod/")
  }

  @Test
  def unknownSinkKindFailsLoud(): Unit = {
    try {
      CopySinkFactory.build(SinkSpec("mystery", "QUANTUM", Map.empty))
      org.junit.jupiter.api.Assertions.fail[Unit]("should have thrown")
    } catch {
      case e: IllegalArgumentException =>
        assertThat(e.getMessage).contains("QUANTUM")
        assertThat(e.getMessage).contains("mystery")
    }
  }

  @Test
  def noSinksConfiguredFallsBackToSingleNoOp(): Unit = {
    val sinks = CopySinkFactory.build(Nil)
    assertThat(sinks.size).isEqualTo(1)
    assertThat(sinks.head.kind).isEqualTo("NOOP")
  }
}
