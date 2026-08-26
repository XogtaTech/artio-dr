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

import org.yaml.snakeyaml.Yaml

import java.io.{FileInputStream, InputStream}
import scala.jdk.CollectionConverters._

/**
 * Configuration for the Artio DR Spark Structured Streaming job.
 *
 * Loaded from the same YAML as the daemon — the job and daemon share the
 * `artio.dr` config block so operators maintain one file. The job reads only
 * the sections it needs (primary cluster addressing, HDFS work dir, Spark
 * window, sink specs).
 *
 * Sink specs are parsed as a list of [[SinkSpec]] records; actual CopySink
 * instantiation is delegated to [[CopySinkFactory]] at runtime so the config
 * loader does not need to know about the concrete sink classes.
 */
final case class SparkJobConfig(
    primaryNameNode: String,
    hdfsWorkDir:     String,
    windowMs:        Long,
    triggerIntervalMs: Long,
    maxFilesPerTrigger: Int,
    sinks:           List[SinkSpec])

/**
 * Minimal parsed representation of a sink config block. The factory interprets
 * the `kind` and the `options` map to construct a concrete CopySink.
 */
final case class SinkSpec(name: String, kind: String, options: Map[String, String])

object SparkJobConfig {

  private val DefaultTriggerMs     = 5000L
  private val DefaultMaxFiles      = 100
  private val DefaultWindowMs      = 1800000L

  def loadFromYaml(path: String): SparkJobConfig = {
    val in = new FileInputStream(path)
    try loadFromYaml(in) finally in.close()
  }

  def loadFromYaml(in: InputStream): SparkJobConfig = {
    val yaml = new Yaml()
    val root = yaml.load[java.util.Map[String, Object]](in)
    require(root != null, "empty config")

    val artio = root.get("artio").asInstanceOf[java.util.Map[String, Object]]
    require(artio != null, "missing artio: section")
    val dr = artio.get("dr").asInstanceOf[java.util.Map[String, Object]]
    require(dr != null, "missing artio.dr: section")

    val primary = dr.get("primary").asInstanceOf[java.util.Map[String, Object]]
    require(primary != null, "missing primary: section")

    val hdfs = dr.get("hdfs").asInstanceOf[java.util.Map[String, Object]]
    require(hdfs != null, "missing hdfs: section")

    val spark = dr.get("spark").asInstanceOf[java.util.Map[String, Object]]
    require(spark != null, "missing spark: section")

    val sinks = Option(dr.get("sinks").asInstanceOf[java.util.List[java.util.Map[String, Object]]])
      .map(_.asScala.toList)
      .getOrElse(Nil)

    SparkJobConfig(
      primaryNameNode    = primary.get("namenode").toString,
      hdfsWorkDir        = hdfs.get("workDir").toString,
      windowMs           = Option(spark.get("windowMs")).map(_.asInstanceOf[Number].longValue).getOrElse(DefaultWindowMs),
      triggerIntervalMs  = Option(spark.get("triggerIntervalMs")).map(_.asInstanceOf[Number].longValue).getOrElse(DefaultTriggerMs),
      maxFilesPerTrigger = Option(spark.get("maxFilesPerTrigger")).map(_.asInstanceOf[Number].intValue).getOrElse(DefaultMaxFiles),
      sinks              = sinks.map(parseSinkSpec))
  }

  private def parseSinkSpec(m: java.util.Map[String, Object]): SinkSpec = {
    val name = m.get("name").toString
    val copy = m.get("copy").asInstanceOf[java.util.Map[String, Object]]
    require(copy != null, s"sink $name missing copy: section")
    val kind = copy.get("kind").toString
    val opts = copy.asScala.collect {
      case (k, v) if k != "kind" && v != null => k -> v.toString
    }.toMap
    SinkSpec(name, kind, opts)
  }
}
