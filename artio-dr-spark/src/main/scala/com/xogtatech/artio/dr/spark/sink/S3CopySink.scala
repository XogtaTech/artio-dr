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
 * Copies to Amazon S3 (or any S3-compatible object store: MinIO, Ceph Radosgw,
 * Wasabi, Backblaze B2, DigitalOcean Spaces).
 *
 * Uses the Hadoop S3A filesystem (`s3a://`) via the `hadoop-aws` module.
 * This is a deliberate choice over the native AWS SDK:
 *
 *   - Spark and Hadoop already know how to configure S3A via core-site.xml,
 *     credential providers, region, endpoint, multipart upload settings
 *   - Same FileSystem API used by HdfsCopySink — zero duplicated transfer code
 *   - S3A internally uses the AWS SDK but presents a stable Hadoop interface
 *
 * Required config keys:
 *   - `bucket`       — destination bucket name
 *   - `sourcePrefix` — source NameNode URI to strip (e.g. `hdfs://primary-nn:8020`)
 *
 * Optional:
 *   - `prefix`       — key prefix inside the bucket (e.g. `primary-prod/`).
 *                      Defaults to empty, placing files at bucket root.
 *   - `region`       — AWS region; sets `fs.s3a.endpoint.region`
 *   - `endpoint`     — S3 endpoint override for non-AWS (MinIO, Ceph)
 *   - `pathStyle`    — `true` for path-style addressing (required for MinIO);
 *                      sets `fs.s3a.path.style.access`
 *   - Credentials: omit to use IAM instance profile / env / assume-role chain.
 *     Explicit keys:
 *       - `accessKey` → `fs.s3a.access.key`
 *       - `secretKey` → `fs.s3a.secret.key`
 *     (Discouraged in production — prefer IAM roles.)
 *
 * Example (AWS S3 with IAM role):
 * {{{
 *   - name: s3-cold-backup
 *     copy:
 *       kind:         S3
 *       bucket:       artio-backup-prod
 *       prefix:       primary-prod/
 *       sourcePrefix: hdfs://primary-nn:8020
 *       region:       us-east-1
 * }}}
 *
 * Example (MinIO):
 * {{{
 *   - name: minio-local-backup
 *     copy:
 *       kind:         S3
 *       bucket:       artio-backup
 *       prefix:       primary-prod/
 *       sourcePrefix: hdfs://primary-nn:8020
 *       endpoint:     http://minio.internal:9000
 *       pathStyle:    "true"
 * }}}
 */
final class S3CopySink(
    name:     String,
    resolver: TargetPathResolver,
    hadoop:   Map[String, String]
) extends AbstractFileSystemSink(name, resolver, hadoop) {
  override val kind: String = "S3"
}

object S3CopySink {

  def fromOptions(name: String, options: Map[String, String]): S3CopySink = {
    val bucket       = options.getOrElse("bucket",
      sys.error(s"S3 sink '$name' requires 'bucket' option"))
    val sourcePrefix = options.getOrElse("sourcePrefix",
      sys.error(s"S3 sink '$name' requires 'sourcePrefix' option"))
    val prefix       = options.getOrElse("prefix", "")

    // target base: s3a://bucket/prefix  (without trailing slash — resolver adds separator)
    val cleanPrefix = prefix.stripPrefix("/").stripSuffix("/")
    val targetBase  = if (cleanPrefix.isEmpty) s"s3a://$bucket" else s"s3a://$bucket/$cleanPrefix"

    val resolver = TargetPathResolver(sourcePrefix, targetBase)

    // Assemble Hadoop conf properties
    val hadoop = scala.collection.mutable.Map[String, String]()

    options.get("region").foreach(r => hadoop("fs.s3a.endpoint.region") = r)
    options.get("endpoint").foreach(e => hadoop("fs.s3a.endpoint") = e)
    options.get("pathStyle").foreach(s => hadoop("fs.s3a.path.style.access") = s)
    options.get("accessKey").foreach(k => hadoop("fs.s3a.access.key") = k)
    options.get("secretKey").foreach(k => hadoop("fs.s3a.secret.key") = k)

    // Allow arbitrary hadoop.fs.s3a.* passthrough
    options.foreach {
      case (k, v) if k.startsWith("hadoop.") => hadoop(k.drop("hadoop.".length)) = v
      case _ => ()
    }

    new S3CopySink(name, resolver, hadoop.toMap)
  }
}
