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
 *   - `allowPlaintextCopy` — `true` turns off the per-file encryption-zone
 *     guard (see [[beforeCopy]]); off by default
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
    name:               String,
    resolver:           TargetPathResolver,
    hadoop:             Map[String, String],
    val allowPlaintextCopy: Boolean = false,
    zones:              EncryptionZoneProbe = HdfsEncryptionZoneProbe
) extends AbstractFileSystemSink(name, resolver, hadoop) {
  override val kind: String = "HDFS"

  private val expectedEzKey: String = hadoop.getOrElse("artio.dr.sink.expectedEzKey", "")

  /**
   * Per-file encryption-zone guard, on unless the sink sets
   * `allowPlaintextCopy: true`.
   *
   * The preflight below checks one configured path once; this checks every
   * file. A file that is in an encryption zone on the primary is refused when
   * its DR target is in none — the FS API would otherwise write it there as
   * plaintext without a word — or, when `expectedEzKey` is set, in a zone
   * keyed differently. The refusal fails that file's task only, before a byte
   * is written, and the driver counts it in
   * `artio_dr_copy_refused_plaintext_total`.
   */
  override protected def beforeCopy(src: java.net.URI, target: java.net.URI): Unit = {
    if (allowPlaintextCopy) return
    if (!zones.sourceEncrypted(src, hadoopConf, name)) return
    zones.targetZoneKey(target, hadoopConf, name) match {
      case None =>
        throw new com.xogtatech.artio.dr.common.PlaintextCopyRefusedException(
          s"Sink '$name': refusing to copy $src: it is in an HDFS encryption zone on the primary " +
          s"but $target is not in any encryption zone on DR, so the copy would be plaintext. " +
          "Create the DR encryption zone, or set allowPlaintextCopy: true on this sink to accept " +
          "a plaintext copy.")
      case Some(key) if expectedEzKey.nonEmpty && key != expectedEzKey =>
        throw new com.xogtatech.artio.dr.common.PlaintextCopyRefusedException(
          s"Sink '$name': refusing to copy $src: $target is in an encryption zone keyed with " +
          s"'$key', not the expected '$expectedEzKey'.")
      case _ =>
    }
  }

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
    val allowPlaintext = options.get("allowPlaintextCopy").exists(_.trim.equalsIgnoreCase("true"))
    new HdfsCopySink(name, resolver, hadoop, allowPlaintext)
  }
}

/**
 * Answers the two questions the encryption-zone guard asks. A trait so tests
 * can stand in for HDFS; serializable because the sink travels to executors.
 */
trait EncryptionZoneProbe extends Serializable {
  def sourceEncrypted(src: java.net.URI, conf: org.apache.hadoop.conf.Configuration, scope: String): Boolean
  /** The key of the zone the target would be written into, or None when it is in none. */
  def targetZoneKey(target: java.net.URI, conf: org.apache.hadoop.conf.Configuration, scope: String): Option[String]
}

object HdfsEncryptionZoneProbe extends EncryptionZoneProbe {

  override def sourceEncrypted(src: java.net.URI, conf: org.apache.hadoop.conf.Configuration,
                               scope: String): Boolean =
    FileSystems.get(src, conf, scope).getFileStatus(new org.apache.hadoop.fs.Path(src)).isEncrypted

  override def targetZoneKey(target: java.net.URI, conf: org.apache.hadoop.conf.Configuration,
                             scope: String): Option[String] =
    FileSystems.get(target, conf, scope) match {
      case dfs: org.apache.hadoop.hdfs.DistributedFileSystem =>
        // The target usually does not exist yet; its zone is its nearest
        // existing ancestor's.
        var path = new org.apache.hadoop.fs.Path(target)
        while (path != null && !dfs.exists(path)) path = path.getParent
        if (path == null) None else Option(dfs.getEZForPath(path)).map(_.getKeyName)
      case _ =>
        // A filesystem without encryption zones: the copy would be plaintext.
        None
    }
}
