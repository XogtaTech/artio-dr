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
 * Rewrites a source HDFS path to a sink-specific target address.
 *
 * Pattern:
 * {{{
 *   src:         hdfs://primary-nn:8020/warehouse/sales.db/orders/f.parq
 *                ──────────────────────┘ └─────────────────────────────┘
 *                sourcePrefixToStrip       relative path
 *
 *   target:      {targetBase}{relativePath}
 *                e.g. s3a://artio-backup/primary-prod/warehouse/sales.db/orders/f.parq
 * }}}
 *
 * @param sourcePrefixToStrip
 *   Substring to strip from the front of source paths. Typically the primary
 *   NameNode URI, e.g. `hdfs://primary-nn:8020`. If a source path does not
 *   start with this prefix, the full source path is used as the relative
 *   portion (after normalizing to start with `/`).
 *
 * @param targetBase
 *   Target base to prepend. For HDFS targets this is `hdfs://dr-nn:8020`.
 *   For S3 it's `s3a://bucket/cluster-prefix`. Must NOT end with a slash —
 *   the relative path is guaranteed to start with one.
 */
final case class TargetPathResolver(sourcePrefixToStrip: String, targetBase: String) extends Serializable {

  require(sourcePrefixToStrip != null && sourcePrefixToStrip.nonEmpty,
    "sourcePrefixToStrip must be non-empty")
  require(targetBase != null && targetBase.nonEmpty,
    "targetBase must be non-empty")

  private val normalizedBase =
    if (targetBase.endsWith("/")) targetBase.dropRight(1) else targetBase

  def resolve(srcPath: String): String = {
    if (srcPath == null || srcPath.isEmpty) {
      throw new IllegalArgumentException("Cannot resolve null/empty source path")
    }
    val relative = relativize(srcPath)
    s"$normalizedBase$relative"
  }

  private def relativize(srcPath: String): String = {
    val trimmed = if (srcPath.startsWith(sourcePrefixToStrip)) {
      srcPath.substring(sourcePrefixToStrip.length)
    } else {
      // Fallback: source path doesn't match expected primary prefix. Use the
      // path portion after the authority (hdfs://x/<path>) if possible.
      val schemeEnd = srcPath.indexOf("://")
      if (schemeEnd >= 0) {
        val afterScheme = srcPath.substring(schemeEnd + 3)
        val firstSlash = afterScheme.indexOf('/')
        if (firstSlash >= 0) afterScheme.substring(firstSlash) else "/" + afterScheme
      } else {
        srcPath
      }
    }
    if (trimmed.startsWith("/")) trimmed else "/" + trimmed
  }
}
