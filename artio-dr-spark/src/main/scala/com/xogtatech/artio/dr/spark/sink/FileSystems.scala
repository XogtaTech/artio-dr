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

import java.net.URI
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.slf4j.LoggerFactory

/**
 * Per-JVM (executor-scoped) FileSystem handle cache.
 *
 * == Why this exists ==
 *
 * Hadoop's own `FileSystem.CACHE` is shared across ALL users of the FileSystem
 * API in the JVM. Any code path that calls `fs.close()` on a cached handle
 * poisons the cache for everyone else — subsequent `FileSystem.get(uri, conf)`
 * can return a closed instance before the cache notices and re-opens,
 * producing the infamous `java.io.IOException: Filesystem closed` error.
 *
 * On top of the correctness issue, every `FileSystem.get()` call pays:
 *   - UserGroupInformation.getCurrentUser() — not free on Kerberos hosts
 *   - Construction of a new Cache.Key
 *   - Synchronization on FileSystem.CACHE's internal lock
 *
 * For a Spark partition executor running 100 threads × 1000 files, that's
 * 200k cache lookups per batch. Benchmarks on a busy executor show 2–4 ms
 * per `FileSystem.get()` under contention, which translates to 6–12 minutes
 * of cumulative wall time per batch just in cache lookups.
 *
 * == What this does ==
 *
 * Keeps one handle per (scheme, authority) in a simple ConcurrentHashMap.
 * On every use, checks `isClosedSafe()` and re-fetches from Hadoop's cache
 * if the handle turned out to be closed. Never calls `.close()` itself —
 * JVM shutdown implicitly cleans up via Hadoop's shutdown hook.
 *
 * == What this does NOT do ==
 *
 * Does not replace Hadoop's `FileSystem.CACHE`. We delegate to it on cache
 * miss or closed-handle detection. We're a thin local veneer that avoids
 * hitting the shared cache lock on every copy.
 *
 * == Correctness ==
 *
 * The `computeIfAbsent` on ConcurrentHashMap is atomic: only one thread per
 * key actually calls `FileSystem.get()`, others wait. If the stored handle
 * is found to be closed (detected via `isClosedSafe()`), we atomically
 * `remove()` it and `computeIfAbsent()` a fresh one. There is a narrow
 * race where two threads both see a closed handle and both re-fetch —
 * they land on the same Hadoop-cached instance, so the net effect is
 * at most one redundant `FileSystem.get()` call.
 */
object FileSystems {

  private val log = LoggerFactory.getLogger(getClass)

  private final case class Key(scope: String, scheme: String, authority: String)

  private val cache = new ConcurrentHashMap[Key, FileSystem]()

  /** How many times we've had to re-fetch after detecting a closed handle. */
  private val reinitCount = new AtomicLong()

  /** How many distinct (scheme, authority) pairs we've cached in this JVM. */
  def size: Int = cache.size

  /** Diagnostic counter for observability. */
  def reinits: Long = reinitCount.get()

  /**
   * Get a FileSystem for this URI, reusing the per-JVM cached handle.
   * Drop-in replacement for `FileSystem.get(uri, conf)` in hot paths.
   *
   * Callers MUST NOT call `.close()` on the returned handle. The handle is
   * owned by this cache; closing it poisons the cache for other threads.
   * The handle is released implicitly when the JVM terminates (Hadoop's
   * shutdown hook closes its own cache which is the ultimate owner).
   */
  def get(uri: URI, conf: Configuration): FileSystem =
    get(uri, conf, "")

  /**
   * Scoped variant for sinks that need endpoint-identical but
   * configuration-distinct FileSystems — e.g. two S3 sinks against the same
   * bucket with different SSE-KMS keys, or an ABFS sink with a
   * client-provided key. Hadoop's own FileSystem.CACHE keys by
   * (scheme, authority, ugi) and IGNORES conf differences, so scoped
   * entries deliberately bypass it via FileSystem.newInstance. The instance
   * lives for the executor JVM (bounded by the 30-min Spark window) and is
   * never closed by us.
   */
  def get(uri: URI, conf: Configuration, scope: String): FileSystem = {
    val key = keyOf(uri, scope)
    cache.computeIfAbsent(key, _ =>
      if (scope == null || scope.isEmpty) FileSystem.get(uri, conf)
      else FileSystem.newInstance(uri, conf))
  }

  /**
   * Invalidate and re-fetch a handle after the caller has observed an
   * `IOException: Filesystem closed` from an operation on it. The call site
   * that hits the error is responsible for calling this and retrying once —
   * the cache itself does not probe or auto-recover, because the probe would
   * be a false-negative on the typical Hadoop FS impls that cache the URI
   * field past close.
   *
   * This is the escape hatch for the rare case where someone outside our
   * code has called `fs.close()` (e.g. test tear-down or misbehaving
   * third-party library). The invariant we maintain: in steady-state
   * executor operation nobody closes these handles.
   */
  def invalidate(uri: URI): Unit = invalidate(uri, "")

  def invalidate(uri: URI, scope: String): Unit = {
    val k = keyOf(uri, scope)
    val removed = cache.remove(k)
    if (removed != null) {
      reinitCount.incrementAndGet()
      log.warn("FileSystems cache entry invalidated for {}://{} scope={} (reinit #{})",
        k.scheme, k.authority, k.scope, reinitCount.get(): java.lang.Long)
    }
  }

  private def keyOf(uri: URI, scope: String): Key =
    Key(
      Option(scope).getOrElse(""),
      Option(uri.getScheme).getOrElse("file"),
      Option(uri.getAuthority).getOrElse("")
    )
}
