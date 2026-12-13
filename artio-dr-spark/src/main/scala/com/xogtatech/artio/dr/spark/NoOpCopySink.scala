// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}

import java.time.Instant

/**
 * Sink that pretends to copy without touching any target.
 *
 * Used for:
 *   - Drop 4 end-to-end integration testing (no target cluster needed)
 *   - Dry-run mode (`-DartioDr.dryRun=true`) for validating the event pipeline
 *     against a busy primary without writing to DR
 *   - Performance baselining: how much throughput can we drive through the
 *     pipeline with target I/O removed?
 *
 * Returns a successful [[CopyCompletion]] with bytesTransferred = fileSize and
 * a deterministic pseudo-checksum derived from the task's txId. Real sinks
 * (Drop 5) return real byte counts and real SHA-256 checksums.
 */
final class NoOpCopySink(override val name: String = "noop") extends SparkCopySink {

  override val kind: String = "NOOP"

  override def execute(task: CopyTask): CopyCompletion = {
    val bytes = task.getOp match {
      case CopyTask.Op.COPY => math.max(task.getFileSize, 0L)
      case _ => 0L
    }
    new CopyCompletion(
      task.getTxId,
      CopyCompletion.Status.OK,
      kind,
      s"noop://$name/${Option(task.getSrcPath).getOrElse("")}",
      bytes,
      f"sha256-placeholder-${task.getTxId}%016d",
      null,
      Instant.now())
  }
}
