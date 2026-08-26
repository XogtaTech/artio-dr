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

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}
import com.xogtatech.artio.dr.spark.SparkCopySink

import java.time.Instant

/**
 * Composes multiple child [[SparkCopySink]]s as a single logical sink.
 *
 * Note that the top-level [[com.xogtatech.artio.dr.spark.CopyBatchProcessor]]
 * already iterates all configured sinks for each task — so configuring two
 * independent sinks at the top level already gives you fan-out.
 *
 * The reason this class exists: operators occasionally want fan-out as a
 * grouped unit. Examples:
 *   - "Copy to HDFS DR + S3 audit log as one atomic unit; report them together"
 *   - "Try primary target first, fall back to secondary if first fails"
 *   - Bundle policy + legal-hold writes as a single named sink in config
 *
 * This implementation does strict sequential fan-out and returns one
 * [[CopyCompletion]] per child. Aggregation (e.g. "one completion representing
 * the whole group") is not provided — individual completions give the operator
 * full visibility per target.
 *
 * Semantics of the returned `execute` result: since [[SparkCopySink.execute]]
 * returns a single [[CopyCompletion]], this sink returns an aggregate status:
 *   - OK  if all children succeeded
 *   - FAILED if any child failed (error message lists failing children)
 *
 * The CopyBatchProcessor's completion writer can be extended in a future drop
 * to record per-child completions; for Drop 5 the aggregate status is the
 * contract.
 */
final class FanoutCopySink(
    override val name: String,
    children:          List[SparkCopySink]
) extends SparkCopySink {

  require(children.nonEmpty, s"FanoutCopySink '$name' must have at least one child")

  override val kind: String = "FANOUT"

  override def execute(task: CopyTask): CopyCompletion = {
    val results = children.map(c => (c, c.execute(task)))
    val allOk   = results.forall(_._2.getStatus == CopyCompletion.Status.OK)
    val totalBytes = results.map(_._2.getBytesTransferred).sum

    if (allOk) {
      new CopyCompletion(
        task.getTxId,
        CopyCompletion.Status.OK,
        kind,
        s"fanout:$name[${children.map(_.name).mkString(",")}]",
        totalBytes,
        null,
        null,
        Instant.now())
    } else {
      val failures = results.collect {
        case (c, cc) if cc.getStatus != CopyCompletion.Status.OK =>
          s"${c.name}[${c.kind}]=${cc.getStatus}:${Option(cc.getErrorMessage).getOrElse("")}"
      }
      new CopyCompletion(
        task.getTxId,
        CopyCompletion.Status.FAILED,
        kind,
        s"fanout:$name",
        totalBytes,
        null,
        s"fanout child failures: ${failures.mkString("; ")}",
        Instant.now())
    }
  }
}
