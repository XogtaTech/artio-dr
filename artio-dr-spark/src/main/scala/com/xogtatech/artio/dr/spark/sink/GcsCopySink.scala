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
 * Copies to Google Cloud Storage.
 *
 * Uses the `gs://` scheme via the Google Cloud Storage Connector for Hadoop
 * (`gcs-connector`). This JAR must be on the Spark classpath — it is not a
 * Maven dependency of Artio DR because it is distributed from Google's own
 * maven coordinates and licensing is handled separately.
 *
 * Required config keys:
 *   - `bucket`       — GCS bucket name
 *   - `sourcePrefix` — source NameNode URI to strip
 *
 * Optional:
 *   - `prefix`            — object prefix inside the bucket
 *   - `projectId`         → `fs.gs.project.id`
 *   - `serviceAccountKey` — path to service account JSON key file on executor
 *                           nodes (→ `google.cloud.auth.service.account.json.keyfile`)
 *   - Omit credentials to use workload-identity / metadata-server auth
 *
 * Example:
 * {{{
 *   - name: gcs-cold-backup
 *     copy:
 *       kind:         GCS
 *       bucket:       artio-backup
 *       prefix:       primary-prod/
 *       sourcePrefix: hdfs://primary-nn:8020
 *       projectId:    my-gcp-project
 * }}}
 */
final class GcsCopySink(
    name:     String,
    resolver: TargetPathResolver,
    hadoop:   Map[String, String]
) extends AbstractFileSystemSink(name, resolver, hadoop) {
  override val kind: String = "GCS"
}

object GcsCopySink {

  def fromOptions(name: String, options: Map[String, String]): GcsCopySink = {
    val bucket       = options.getOrElse("bucket",
      sys.error(s"GCS sink '$name' requires 'bucket' option"))
    val sourcePrefix = options.getOrElse("sourcePrefix",
      sys.error(s"GCS sink '$name' requires 'sourcePrefix' option"))
    val prefix       = options.getOrElse("prefix", "")

    val cleanPrefix = prefix.stripPrefix("/").stripSuffix("/")
    val targetBase = if (cleanPrefix.isEmpty) s"gs://$bucket" else s"gs://$bucket/$cleanPrefix"

    val resolver = TargetPathResolver(sourcePrefix, targetBase)

    val hadoop = scala.collection.mutable.Map[String, String]()
    hadoop("fs.gs.impl") = "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
    hadoop("fs.AbstractFileSystem.gs.impl") = "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"

    options.get("projectId").foreach(p => hadoop("fs.gs.project.id") = p)
    options.get("serviceAccountKey").foreach { k =>
      hadoop("google.cloud.auth.service.account.enable") = "true"
      hadoop("google.cloud.auth.service.account.json.keyfile") = k
    }

    options.foreach {
      case (k, v) if k.startsWith("hadoop.") => hadoop(k.drop("hadoop.".length)) = v
      case _ => ()
    }

    new GcsCopySink(name, resolver, hadoop.toMap)
  }
}
