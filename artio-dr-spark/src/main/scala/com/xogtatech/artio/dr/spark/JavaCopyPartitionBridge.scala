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

import scala.jdk.CollectionConverters._

/**
 * Java-callable entry point into the Scala copy engine.
 *
 * The daemon (`artio-dr-core`) deliberately does not depend on this module —
 * see `SparkCopyDispatcher.CopyPartitionFactory`, which exists so the control
 * plane stays Scala-free. The daemon therefore reaches the copy engine
 * reflectively, and reflection across Scala's own collection and case-class
 * types is unpleasant. This object is the seam: every parameter and return
 * type below is a plain Java type, so the daemon-side bridge needs exactly one
 * `Class.forName` and one `Method.invoke`.
 *
 * Sink specs arrive as a list of flat string maps. Two reserved keys carry
 * identity — `name` and `kind`; every other entry is passed through to the
 * concrete sink's `fromOptions` as-is.
 */
object JavaCopyPartitionBridge {

  /** Reserved keys in a sink option map — identity, not sink options. */
  private val NameKey = "name"
  private val KindKey = "kind"

  /**
   * Build the executor-side partition function for a set of copy sinks.
   *
   * @param specs       one flat map per sink; must contain `name` and `kind`
   * @param concurrency how many path-groups one partition may execute at once
   * @return a Spark `FlatMapFunction`, or `null` when `specs` is empty — the
   *         daemon reads null as "no copy sinks configured" and falls back to
   *         its control-plane-only path rather than copying to a NOOP sink.
   */
  def createPartitionFunction(
      specs:       java.util.List[java.util.Map[String, String]],
      concurrency: Int): FlatMapFunction[java.util.Iterator[java.util.List[CopyTask]], CopyCompletion] = {

    if (specs == null || specs.isEmpty) return null

    val parsed: List[SinkSpec] = specs.asScala.toList.map { m =>
      val opts = m.asScala.toMap
      val name = opts.getOrElse(NameKey,
        sys.error(s"Copy sink spec is missing required key '$NameKey': $opts"))
      val kind = opts.getOrElse(KindKey,
        sys.error(s"Copy sink '$name' is missing required key '$KindKey'"))
      SinkSpec(name, kind, opts - NameKey - KindKey)
    }

    new CopyPartitionExecutor(CopySinkFactory.build(parsed), concurrency)
  }
}
