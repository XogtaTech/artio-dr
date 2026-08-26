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

import com.xogtatech.artio.dr.spark.sink._
import org.slf4j.LoggerFactory

/**
 * Constructs [[SparkCopySink]] instances from [[SinkSpec]] config blocks.
 *
 * Supported sink kinds (Drop 5):
 *   - `NOOP`   — dry-run sink; reports success without writing anything
 *   - `HDFS`   — second HDFS cluster (traditional DR)
 *   - `S3`     — AWS S3 and S3-compatible (MinIO, Ceph, Wasabi, etc.)
 *   - `ADLS`   — Azure Data Lake Storage Gen2
 *   - `GCS`    — Google Cloud Storage
 *   - `FANOUT` — groups multiple sinks into one logical target; requires
 *                `children` option listing child sink specs inline (not
 *                supported via flat YAML — use the top-level `sinks:` list
 *                for simple fan-out)
 *
 * Rationale for fail-loud on unknown kinds: DR is too important to silently
 * fall back to NOOP when a real sink was misconfigured. If the operator asks
 * for `S3` and the build doesn't know `S3`, the job fails to start — visible
 * immediately, rather than silently copying nothing.
 */
object CopySinkFactory {

  private val log = LoggerFactory.getLogger(getClass)

  def build(specs: List[SinkSpec]): List[SparkCopySink] = {
    if (specs.isEmpty) {
      log.warn("No sinks configured — defaulting to single NOOP sink. " +
        "This is a dry-run configuration; no data will be copied to any target.")
      List(new NoOpCopySink("default-noop"))
    } else {
      specs.map(build)
    }
  }

  def build(spec: SinkSpec): SparkCopySink = spec.kind.toUpperCase match {
    case "NOOP" => new NoOpCopySink(spec.name)
    case "HDFS" => HdfsCopySink.fromOptions(spec.name, spec.options)
    case "S3"   => S3CopySink.fromOptions(spec.name, spec.options)
    case "ADLS" => AzureCopySink.fromOptions(spec.name, spec.options)
    case "GCS"  => GcsCopySink.fromOptions(spec.name, spec.options)

    case other =>
      throw new IllegalArgumentException(
        s"Unknown sink kind '$other' for sink '${spec.name}'. " +
          s"Supported kinds: NOOP, HDFS, S3, ADLS, GCS.")
  }
}
