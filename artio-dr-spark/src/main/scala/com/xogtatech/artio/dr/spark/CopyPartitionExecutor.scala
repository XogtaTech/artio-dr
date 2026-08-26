/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.spark

import com.xogtatech.artio.dr.common.{CopyCompletion, CopyTask}
import org.apache.spark.api.java.function.FlatMapFunction

import java.time.Instant
import java.util.concurrent.{Executors, Future, TimeUnit}
import java.util.{List => JList}
import scala.jdk.CollectionConverters._

/**
 * Executor-side partition function for copy dispatch.
 *
 * One instance per RDD partition. Drains its input iterator into a bounded thread
 * pool, executing each copy task against every configured sink concurrently within
 * the partition. Emits a CopyCompletion per (task × sink) pair.
 *
 * Per-partition thread pool sizing:
 *   - `concurrency` passed in from the driver (typically 4–8)
 *   - Small pool per partition × many partitions = good overall parallelism without
 *     creating thousands of threads on any one executor
 *
 * Why per-partition pool (not per-executor): Spark already provides executor-level
 * task scheduling. Each partition is a Spark task. Having a small pool inside each
 * task for per-file concurrency pairs well with Spark's task scheduler, and the pool
 * is cleanly created-and-disposed per partition, avoiding cross-partition lifecycle
 * complexity.
 *
 * Serialization note: this class is serialized by Spark and sent to executors. It
 * captures the sink list by value (sinks implement Serializable). Any dependency
 * we add here must itself be serializable — that's why the daemon constructs this
 * with a pre-built sink list rather than a factory closure.
 */
@SerialVersionUID(1L)
final class CopyPartitionExecutor(
    sinks:       List[SparkCopySink],
    concurrency: Int
) extends FlatMapFunction[java.util.Iterator[java.util.List[CopyTask]], CopyCompletion] with Serializable {

  require(sinks.nonEmpty,       "CopyPartitionExecutor requires at least one sink")
  require(concurrency >= 1,     "concurrency must be >= 1")

  /**
   * Each element of `groups` is every task for one DR path, already ordered by
   * txId on the driver. A group is the unit of concurrency: its tasks run
   * sequentially on a single thread, distinct groups run in parallel.
   *
   * Sequencing within a group is a correctness requirement, not a tuning knob.
   * The tasks in a group all mutate the same path, so the last writer decides
   * the outcome regardless of txId. An overwrite arrives as a DELETE of the
   * clobbered target followed by a COPY of its replacement; run concurrently, a
   * DELETE landing after its COPY silently discards freshly replicated data.
   */
  override def call(groups: java.util.Iterator[java.util.List[CopyTask]]): java.util.Iterator[CopyCompletion] = {
    val pool = Executors.newFixedThreadPool(concurrency)
    try {
      val futures = scala.collection.mutable.ArrayBuffer.empty[Future[List[CopyCompletion]]]

      // Submit each path-group to the pool. Within a group, tasks execute in
      // txId order; each task runs against all sinks.
      val it = groups.asScala
      while (it.hasNext) {
        val group = it.next().asScala.toList
        val f: Future[List[CopyCompletion]] = pool.submit(new java.util.concurrent.Callable[List[CopyCompletion]] {
          override def call(): List[CopyCompletion] =
            group.flatMap(task => sinks.map(sink => executeSafely(sink, task)))
        })
        futures += f
      }

      // Collect — preserves per-group completion as submitted
      val out = scala.collection.mutable.ArrayBuffer.empty[CopyCompletion]
      futures.foreach { f =>
        try {
          out ++= f.get(30, TimeUnit.MINUTES)
        } catch {
          case t: Throwable =>
            // Per-future catastrophic failure — record FAILED completion per sink
            out ++= sinks.map { sink =>
              new CopyCompletion(
                -1L,
                CopyCompletion.Status.FAILED,
                sink.kind,
                null,
                0L,
                null,
                s"partition-executor future failed: ${t.getClass.getSimpleName}: ${t.getMessage}",
                Instant.now())
            }
        }
      }
      out.iterator.asJava
    } finally {
      // Flush per-partition buffered side outputs (WORM journal etc.).
      // Failures here are logged inside flushPartition implementations and
      // must not lose the completions already collected.
      sinks.foreach { s =>
        try s.flushPartition()
        catch { case t: Throwable =>
          org.slf4j.LoggerFactory.getLogger(getClass)
            .error(s"flushPartition failed for sink ${s.name}", t) }
      }
      pool.shutdown()
      if (!pool.awaitTermination(5, TimeUnit.MINUTES)) {
        pool.shutdownNow()
      }
    }
  }

  /**
   * Invokes sink.execute and catches any Throwable that escapes the sink's own
   * try/catch. Real sinks already translate failures into FAILED completions;
   * this is a final safety net.
   */
  private def executeSafely(sink: SparkCopySink, task: CopyTask): CopyCompletion = {
    try {
      sink.execute(task)
    } catch {
      case t: Throwable =>
        new CopyCompletion(
          task.getTxId,
          CopyCompletion.Status.FAILED,
          sink.kind,
          null,
          0L,
          null,
          s"sink execute threw: ${t.getClass.getSimpleName}: ${t.getMessage}",
          Instant.now())
    }
  }
}
