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

/**
 * Copies to a second HDFS cluster — the traditional DR use case.
 *
 * Required config keys in [[com.xogtatech.artio.dr.spark.SinkSpec.options]]:
 *   - `namenode`     — DR cluster NameNode URI, e.g. `hdfs://dr-nn:8020`
 *   - `sourcePrefix` — source NameNode URI to strip, e.g. `hdfs://primary-nn:8020`
 *
 * Optional:
 *   - `pathMap.from` / `pathMap.to` — explicit override of source/target prefix
 *     (defaults to stripping `sourcePrefix` and prepending `namenode`)
 *   - `hadoop.<anything>` — arbitrary Hadoop conf properties to set on the
 *     executor-local Configuration (e.g. Kerberos settings)
 *
 * Example config:
 * {{{
 *   sinks:
 *     - name: dr-cluster-primary
 *       copy:
 *         kind: HDFS
 *         namenode:     hdfs://dr-nn:8020
 *         sourcePrefix: hdfs://primary-nn:8020
 * }}}
 */
final class HdfsCopySink(
    name:     String,
    resolver: TargetPathResolver,
    hadoop:   Map[String, String]
) extends AbstractFileSystemSink(name, resolver, hadoop) {
  override val kind: String = "HDFS"

  /**
   * Encryption-zone preflight for key-disjoint DR deployments.
   *
   * When primary and DR deliberately use DIFFERENT KMS instances/keys
   * (ransomware isolation: a compromised primary key cannot decrypt DR),
   * the FS-API decrypt/re-encrypt copy path is the correct mechanism — but
   * ONLY if the target path actually sits inside an encryption zone keyed
   * with the DR key. If the operator forgot to create the zone, data lands
   * on DR in PLAINTEXT with no error. This check turns that silent
   * catastrophe into a fail-fast at first task execution on each executor.
   *
   * Configure per sink:
   *   artio.dr.sink.ezCheckPath   — a path inside the expected zone,
   *                                  e.g. hdfs://dr-nn:8020/warehouse
   *   artio.dr.sink.expectedEzKey — the DR KMS key name the zone must use
   */
  @transient private lazy val ezPreflight: Unit = {
    val checkPath = hadoop.getOrElse("artio.dr.sink.ezCheckPath", "")
    val expected  = hadoop.getOrElse("artio.dr.sink.expectedEzKey", "")
    if (checkPath.nonEmpty && expected.nonEmpty) {
      val uri  = java.net.URI.create(checkPath)
      val conf = new org.apache.hadoop.conf.Configuration()
      hadoop.foreach { case (k, v) => conf.set(k, v) }
      val dfs = FileSystems.get(uri, conf, name) match {
        case d: org.apache.hadoop.hdfs.DistributedFileSystem => d
        case other => sys.error(
          s"Sink '$name': ezCheckPath must be an hdfs:// path, got ${other.getClass.getSimpleName}")
      }
      val ez = dfs.getEZForPath(new org.apache.hadoop.fs.Path(uri.getPath))
      if (ez == null) {
        sys.error(s"Sink '$name': $checkPath is NOT inside an encryption zone. " +
          s"Expected zone keyed with '$expected'. Create the zone on DR before " +
          s"enabling replication, or copied data will land in plaintext.")
      }
      if (ez.getKeyName != expected) {
        sys.error(s"Sink '$name': $checkPath is in an encryption zone keyed with " +
          s"'${ez.getKeyName}' but expected '$expected'. Refusing to copy.")
      }
    }
  }

  override def execute(task: com.xogtatech.artio.dr.common.CopyTask)
      : com.xogtatech.artio.dr.common.CopyCompletion = {
    ezPreflight   // lazy val — evaluated once per executor, throws on mismatch
    super.execute(task)
  }
}

object HdfsCopySink {

  def fromOptions(name: String, options: Map[String, String]): HdfsCopySink = {
    val namenode     = options.getOrElse("namenode",
      sys.error(s"HDFS sink '$name' requires 'namenode' option"))
    val sourcePrefix = options.getOrElse("sourcePrefix",
      sys.error(s"HDFS sink '$name' requires 'sourcePrefix' option"))

    val resolver = TargetPathResolver(sourcePrefix, namenode)
    val hadoop   = options.collect {
      case (k, v) if k.startsWith("hadoop.") => k.drop("hadoop.".length) -> v
    }
    new HdfsCopySink(name, resolver, hadoop)
  }
}
