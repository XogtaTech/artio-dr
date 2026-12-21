// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import com.xogtatech.artio.dr.common.ProxyEnvironment
import org.apache.hadoop.conf.Configuration
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class HadoopProxyTest {

  private def mapping(env: Map[String, String]): ProxyEnvironment.Mapping =
    ProxyEnvironment.plan(k => env.getOrElse(k, null), (_: String) => null)

  private def conf(props: (String, String)*): Configuration = {
    val c = new Configuration(false)
    props.foreach { case (k, v) => c.set(k, v) }
    c
  }

  @Test
  def theS3aAndGcsConnectorsGetTheProxy(): Unit = {
    val c = conf()
    HadoopProxy.configure(c, mapping(Map("HTTPS_PROXY" -> "http://ops:pa55word@proxy.corp:3128")), null)
    assertThat(c.get("fs.s3a.proxy.host")).isEqualTo("proxy.corp")
    assertThat(c.get("fs.s3a.proxy.port")).isEqualTo("3128")
    assertThat(c.get("fs.gs.proxy.address")).isEqualTo("proxy.corp:3128")
    assertThat(c.get("fs.s3a.proxy.password")).isNull()
    assertThat(c.get("fs.s3a.proxy.username")).isNull()
  }

  @Test
  def theOperatorsOwnOptionsWin(): Unit = {
    val c = conf("fs.s3a.proxy.host" -> "s3-proxy.corp", "fs.gs.proxy.address" -> "gcs-proxy.corp:8080")
    HadoopProxy.configure(c, mapping(Map("HTTPS_PROXY" -> "proxy.corp:3128")), null)
    assertThat(c.get("fs.s3a.proxy.host")).isEqualTo("s3-proxy.corp")
    assertThat(c.get("fs.s3a.proxy.port")).isNull()
    assertThat(c.get("fs.gs.proxy.address")).isEqualTo("gcs-proxy.corp:8080")
  }

  @Test
  def noProxyKeepsAnEndpointDirect(): Unit = {
    val c = conf("fs.s3a.endpoint" -> "https://minio.corp:9000", "fs.gs.storage.root.url" -> "https://gcs.local.corp")
    HadoopProxy.configure(c, mapping(Map("HTTPS_PROXY" -> "proxy.corp:3128", "NO_PROXY" -> "minio.corp,.local.corp")), null)
    assertThat(c.get("fs.s3a.proxy.host")).isNull()
    assertThat(c.get("fs.gs.proxy.address")).isNull()

    val metadata = conf("fs.s3a.endpoint" -> "169.254.169.254")
    HadoopProxy.configure(metadata, mapping(Map("HTTPS_PROXY" -> "proxy.corp:3128")), null)
    assertThat(metadata.get("fs.s3a.proxy.host")).isNull()

    // A NO_PROXY port is honoured: the same store on another port is proxied,
    // and .name keeps only names under it direct.
    val ported = conf("fs.s3a.endpoint" -> "https://minio.corp:9443", "fs.gs.storage.root.url" -> "https://local.corp")
    HadoopProxy.configure(ported, mapping(Map("HTTPS_PROXY" -> "proxy.corp:3128", "NO_PROXY" -> "minio.corp:9000,.local.corp")), null)
    assertThat(ported.get("fs.s3a.proxy.host")).isEqualTo("proxy.corp")
    assertThat(ported.get("fs.gs.proxy.address")).isEqualTo("proxy.corp:3128")
  }

  @Test
  def noProxyConfiguredSetsNothing(): Unit = {
    val c = conf()
    HadoopProxy.configure(c, mapping(Map.empty), null)
    assertThat(c.get("fs.s3a.proxy.host")).isNull()
    assertThat(c.get("fs.gs.proxy.address")).isNull()
  }
}
