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

/**
 * Executor-side view of a copy sink.
 *
 * Intentionally kept separate from the richer `com.xogtatech.artio.dr.sink.CopySink`
 * interface on the daemon side — the daemon's CopySink may reference types
 * (`MetadataSink`, observability hooks) that are not available in Spark
 * executors. This executor-side interface carries only what the copy
 * executor needs: a `kind` label, a `name`, and an `execute` method.
 *
 * Must be serializable so it ships to executors. Implementations should either:
 *   - be stateless plus config-only (serializable by default), or
 *   - lazily initialize heavy state (FileSystem handles, S3 clients) inside
 *     `execute` using a per-executor cache pattern.
 */
trait SparkCopySink extends Serializable {

  def kind: String         // "HDFS" | "S3" | "ADLS" | "GCS" | "NOOP" ...
  def name: String

  def execute(task: CopyTask): CopyCompletion

  /**
   * Called once per Spark partition after all tasks in the partition have
   * executed. Sinks with buffered side-outputs (e.g. the WORM journal)
   * flush here. Default no-op.
   */
  def flushPartition(): Unit = {}
}
