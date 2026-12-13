// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.spark.sink

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}
import com.xogtatech.artio.dr.spark.{NoOpCopySink, SparkCopySink}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}
import org.junit.jupiter.api.Test

import java.time.Instant
import java.util.Collections

class FanoutCopySinkTest {

  private val sampleTask = new CopyTask(
    1L, CopyTask.Op.COPY,
    "hdfs://primary-nn/warehouse/db.db/t/f.parq", null,
    2048L, Collections.emptyList[String](),
    "db.t", "db", "t", null)

  @Test
  def allChildrenSucceedYieldsAggregateOk(): Unit = {
    val fanout = new FanoutCopySink(
      "fan-1",
      List(new NoOpCopySink("child-a"), new NoOpCopySink("child-b")))

    val result = fanout.execute(sampleTask)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.OK)
    assertThat(result.getSinkKind).isEqualTo("FANOUT")
    assertThat(result.getTargetAddress).contains("child-a").contains("child-b")
    // Bytes are summed across children
    assertThat(result.getBytesTransferred).isEqualTo(2048L * 2)
  }

  @Test
  def anyChildFailureYieldsAggregateFailed(): Unit = {
    val failing = new SparkCopySink {
      override val kind = "TEST_FAIL"
      override val name = "broken-child"
      override def execute(t: CopyTask): CopyCompletion =
        new CopyCompletion(t.getTxId, CopyCompletion.Status.FAILED,
          kind, null, 0L, null, "simulated failure", Instant.now())
    }
    val fanout = new FanoutCopySink("fan-2", List(new NoOpCopySink("good"), failing))

    val result = fanout.execute(sampleTask)
    assertThat(result.getStatus).isEqualTo(CopyCompletion.Status.FAILED)
    assertThat(result.getErrorMessage).contains("broken-child").contains("simulated failure")
  }

  @Test
  def emptyChildListIsRejected(): Unit = {
    assertThatThrownBy(() => new FanoutCopySink("empty", Nil))
      .isInstanceOf(classOf[IllegalArgumentException])
  }
}
