// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import java.net.URI
import java.util.concurrent.atomic.AtomicBoolean

import com.xogtatech.artio.dr.common.ProxyEnvironment
import org.apache.hadoop.conf.Configuration
import org.slf4j.LoggerFactory

/**
 * HTTPS_PROXY and NO_PROXY for the object-store connectors a copy sink writes
 * through, on the executor.
 *
 * The executor's JVM gets the proxy as its own properties
 * (ProxyEnvironment.applyToSystemProperties), which is what the ABFS
 * connector reads. The s3a and gcs connectors read only their own options,
 * so those are set from the same rule (the proxy it picks for the store's
 * endpoint, its port honoured), unless the sink's Hadoop properties set them
 * already (the operator's choice wins) or the rule keeps the endpoint direct. The driver carries the variables to the executors
 * (spark.executorEnv, see SparkContextHolder). TLS is end to end through the
 * proxy's CONNECT tunnel, verified against the store's name.
 */
object HadoopProxy {

  private val log = LoggerFactory.getLogger(getClass)
  private val said = new AtomicBoolean()

  /** Applies the mapping to this JVM and to `conf`. */
  def configure(conf: Configuration): Unit = {
    val mapping = ProxyEnvironment.applyToSystemProperties()
    if (said.compareAndSet(false, true)) {
      mapping.warnings().forEach(w => log.warn("Proxy: {}", w))
      mapping.summary().ifPresent(s => log.warn("Proxy: {}", s))
    }
    configure(conf, mapping, System.getenv("KUBERNETES_SERVICE_HOST"))
  }

  /**
   * The connector options for `mapping`, each only where unset: the proxy
   * the rule picks for the store's endpoint (none when NO_PROXY or the
   * always-direct rule keeps it direct). `kubernetesHost` is unused: the
   * mapping's rule already carries KUBERNETES_SERVICE_HOST.
   */
  def configure(conf: Configuration, mapping: ProxyEnvironment.Mapping, kubernetesHost: String): Unit = {
    if (!mapping.config().configured()) return
    def proxyFor(endpoint: String, default: String): Option[ProxyEnvironment.Proxy] = {
      val p = mapping.config().proxyFor(uriOf(endpoint, default))
      if (p.isPresent) Some(p.get()) else None
    }
    if (unset(conf, "fs.s3a.proxy.host"))
      proxyFor(conf.get("fs.s3a.endpoint"), "s3.amazonaws.com").foreach { proxy =>
        conf.set("fs.s3a.proxy.host", proxy.host())
        if (unset(conf, "fs.s3a.proxy.port")) conf.set("fs.s3a.proxy.port", proxy.port().toString)
      }
    if (unset(conf, "fs.gs.proxy.address"))
      proxyFor(conf.get("fs.gs.storage.root.url"), "storage.googleapis.com").foreach { proxy =>
        conf.set("fs.gs.proxy.address", proxy.hostPort())
      }
  }

  private def unset(conf: Configuration, key: String): Boolean = {
    val v = conf.get(key)
    v == null || v.trim.isEmpty
  }

  /** An endpoint given as a URL or as host[:port] (https), as a URI. */
  private[sink] def uriOf(endpoint: String, default: String): URI = {
    val e = if (endpoint == null || endpoint.trim.isEmpty) default else endpoint.trim
    val withScheme = if (e.contains("://")) e else "https://" + e
    try new URI(withScheme)
    catch { case _: Exception => new URI("https://" + default) }
  }
}
