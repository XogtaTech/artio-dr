// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

import java.util.Collections

class NoOpCopySinkTest {

  @Test
  def copyTaskReportsFileSizeAsBytesTransferred(): Unit = {
    val sink = new NoOpCopySink("t1")
    val task = new CopyTask(
      42L,
      CopyTask.Op.COPY,
      "hdfs://primary-nn/warehouse/sales.db/orders/dt=2026-04-16/f.parq",
      null,
      128L * 1024 * 1024,
      Collections.emptyList(),
      "sales.orders/dt=2026-04-16",
      "sales", "orders", "dt=2026-04-16")

    val result = sink.execute(task)

    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(result.getSinkKind).isEqualTo("NOOP")
    assertThat(result.getBytesTransferred).isEqualTo(128L * 1024 * 1024)
    assertThat(result.getTxId).isEqualTo(42L)
    assertThat(result.getSha256).contains("0000000000000042")
  }

  @Test
  def deleteTaskReportsZeroBytes(): Unit = {
    val sink = new NoOpCopySink("t2")
    val task = new CopyTask(
      100L, CopyTask.Op.DELETE,
      "hdfs://nn/warehouse/db.db/t/old.parq", null,
      -1L, Collections.emptyList(),
      "db.t", "db", "t", null)

    val r = sink.execute(task)
    assertThat(r.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(r.getBytesTransferred).isEqualTo(0L)
  }

  @Test
  def nameIsPreservedForMultipleNoopSinks(): Unit = {
    val a = new NoOpCopySink("backup-audit")
    val b = new NoOpCopySink("test-harness")
    assertThat(a.name).isEqualTo("backup-audit")
    assertThat(b.name).isEqualTo("test-harness")
  }
}
