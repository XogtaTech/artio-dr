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

import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.Test

class TargetPathResolverTest {

  @Test
  def hdfsToHdfsPathRewrite(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "hdfs://dr-nn:8020")
    val src = "hdfs://primary-nn:8020/warehouse/sales.db/orders/dt=2026-04-16/f.parq"
    assertThat(r.resolve(src))
      .isEqualTo("hdfs://dr-nn:8020/warehouse/sales.db/orders/dt=2026-04-16/f.parq")
  }

  @Test
  def hdfsToS3WithPrefixRewrite(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "s3a://artio-backup/primary-prod")
    val src = "hdfs://primary-nn:8020/warehouse/sales.db/orders/f.parq"
    assertThat(r.resolve(src))
      .isEqualTo("s3a://artio-backup/primary-prod/warehouse/sales.db/orders/f.parq")
  }

  @Test
  def trailingSlashOnTargetBaseIsTolerated(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "s3a://artio-backup/primary-prod/")
    assertThat(r.resolve("hdfs://primary-nn:8020/x/y.parq"))
      .isEqualTo("s3a://artio-backup/primary-prod/x/y.parq")
  }

  @Test
  def sourcePathWithoutExpectedPrefixFallsBackToAuthorityStrip(): Unit = {
    // Path from a different source NN — we fall back to stripping any scheme+authority
    val r = TargetPathResolver("hdfs://primary-nn:8020", "s3a://artio-backup/primary-prod")
    val src = "hdfs://other-nn:8020/warehouse/x.parq"
    assertThat(r.resolve(src))
      .isEqualTo("s3a://artio-backup/primary-prod/warehouse/x.parq")
  }

  @Test
  def pathWithoutSchemeFallsBackToRawPath(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "s3a://artio-backup")
    // absolute path without scheme
    assertThat(r.resolve("/warehouse/x.parq")).isEqualTo("s3a://artio-backup/warehouse/x.parq")
  }

  @Test
  def emptyOrNullSourceRaises(): Unit = {
    val r = TargetPathResolver("hdfs://primary-nn:8020", "s3a://bucket")
    assertThatThrownBy(() => r.resolve(null))
      .isInstanceOf(classOf[IllegalArgumentException])
    assertThatThrownBy(() => r.resolve(""))
      .isInstanceOf(classOf[IllegalArgumentException])
  }

  @Test
  def emptyConfigRaises(): Unit = {
    assertThatThrownBy(() => TargetPathResolver("", "hdfs://x"))
      .isInstanceOf(classOf[IllegalArgumentException])
    assertThatThrownBy(() => TargetPathResolver("hdfs://x", ""))
      .isInstanceOf(classOf[IllegalArgumentException])
  }
}
