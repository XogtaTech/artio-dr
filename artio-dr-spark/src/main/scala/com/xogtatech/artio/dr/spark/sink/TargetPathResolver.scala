// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import com.xogtatech.artio.dr.common.SafePath
import com.xogtatech.artio.dr.common.SafePath.UnsafePathException

import scala.jdk.CollectionConverters._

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
 * The relative path is a list of segments, never cleaned (SafePath): a
 * `..`, `.` or empty segment, traversal hidden behind one percent-decode, a
 * second layer of encoding, a backslash or a control character is refused
 * with an [[UnsafePathException]] — Hadoop's `Path` would otherwise
 * normalise `/warehouse/../../etc` to `/etc` on the target. The source prefix
 * is stripped only at a segment boundary; a qualified source path must carry
 * exactly the prefix's scheme and authority (the authority compared
 * case-insensitively, as host names are) and is refused otherwise, never
 * stripped. A path outside the prefix's path part is refused too: it would
 * land beside the paths inside it.
 *
 * [[resolve]] answers only strictly beneath `targetBase` — it is what every
 * delete, overwrite, rename and attribute change uses, so the target root
 * itself can never be one of those. [[resolveAllowingRoot]] also accepts the
 * source root, for a MKDIR or a subtree walk.
 *
 * @param sourcePrefixToStrip
 *   The primary's prefix, e.g. `hdfs://primary-nn:8020` or
 *   `hdfs://primary-nn:8020/warehouse`. Cluster-local source paths
 *   (`/warehouse/x`) are read as being on this cluster.
 *
 * @param targetBase
 *   Target base to prepend. For HDFS targets this is `hdfs://dr-nn:8020`.
 *   For S3 it's `s3a://bucket/cluster-prefix`.
 */
final case class TargetPathResolver(sourcePrefixToStrip: String, targetBase: String) extends Serializable {

  require(sourcePrefixToStrip != null && sourcePrefixToStrip.nonEmpty,
    "sourcePrefixToStrip must be non-empty")
  require(targetBase != null && targetBase.nonEmpty,
    "targetBase must be non-empty")

  private val normalizedPrefix =
    if (sourcePrefixToStrip.length > 1 && sourcePrefixToStrip.endsWith("/") &&
        !sourcePrefixToStrip.endsWith("://"))
      sourcePrefixToStrip.dropRight(1)
    else sourcePrefixToStrip

  private val normalizedBase =
    if (targetBase.endsWith("/")) targetBase.dropRight(1) else targetBase

  /** The prefix's scheme and authority, when it has them. */
  private val prefixQualified: Option[(String, String)] =
    Option(SafePath.splitQualified(normalizedPrefix)).map(p => (p(0), p(1)))

  /** The prefix's path part, as segments — refused at construction if unclean. */
  private val prefixSegments: List[String] = {
    val pathPart = Option(SafePath.pathPart(normalizedPrefix)).getOrElse(
      throw new IllegalArgumentException(
        s"sourcePrefixToStrip '$sourcePrefixToStrip' is not scheme://authority[/path], scheme:/path or an absolute path"))
    SafePath.segments(pathPart, true).asScala.toList
  }

  // The base's own path part must be clean too: it is Artio's setting.
  Option(SafePath.pathPart(normalizedBase)).foreach(p => SafePath.segments(p, true))

  /** The target strictly beneath `targetBase`; the root itself is refused. */
  def resolve(srcPath: String): String = {
    val segments = relativeSegments(srcPath)
    if (segments.isEmpty) {
      throw new UnsafePathException(srcPath,
        "names the replication root itself; delete, overwrite, rename and attribute changes apply only beneath it")
    }
    render(segments)
  }

  /** The target, which may be `targetBase` itself (MKDIR, subtree walks). */
  def resolveAllowingRoot(srcPath: String): String = render(relativeSegments(srcPath))

  private def render(segments: List[String]): String =
    if (segments.isEmpty) normalizedBase else normalizedBase + "/" + segments.mkString("/")

  private def relativeSegments(srcPath: String): List[String] = {
    if (srcPath == null || srcPath.isEmpty) {
      throw new IllegalArgumentException("Cannot resolve null/empty source path")
    }
    val local: String =
      if (srcPath == normalizedPrefix) "/"
      else if (srcPath.startsWith(normalizedPrefix + "/")) srcPath.substring(normalizedPrefix.length)
      else if (srcPath.startsWith("/")) srcPath
      else Option(SafePath.splitQualified(srcPath)) match {
        case Some(Array(scheme, authority, rest)) if prefixQualified.exists { case (ps, pa) =>
              ps == scheme && SafePath.sameAuthority(pa, authority) } =>
          rest
        case _ =>
          throw new UnsafePathException(srcPath,
            s"its scheme and authority are not the configured source prefix '$sourcePrefixToStrip'")
      }
    // A prefix-stripped remainder is relative to the prefix's path already.
    val alreadyStripped = srcPath == normalizedPrefix || srcPath.startsWith(normalizedPrefix + "/")
    val segments = try SafePath.segments(local, false).asScala.toList
      catch { case e: UnsafePathException => throw e.relabel(srcPath) }
    if (alreadyStripped) segments
    else if (segments.startsWith(prefixSegments)) segments.drop(prefixSegments.length)
    else throw new UnsafePathException(srcPath, s"outside the configured source prefix '$sourcePrefixToStrip'")
  }
}
