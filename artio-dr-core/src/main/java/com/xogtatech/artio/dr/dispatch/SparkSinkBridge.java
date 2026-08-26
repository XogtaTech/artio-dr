/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.dispatch;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.CopyTask;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Daemon-side seam onto the Scala copy engine in {@code artio-dr-spark}.
 *
 * <p>The control plane stays Scala-free by design, so the copy engine is
 * reached reflectively rather than by a compile-time dependency. The Scala
 * side exposes a single Java-typed entry point —
 * {@code JavaCopyPartitionBridge.createPartitionFunction} — which this class
 * locates once and invokes per batch.
 *
 * <p><b>Absent module is not an error.</b> When {@code artio-dr-spark} is not
 * on the classpath (control-plane-only deployments, and the daemon's own unit
 * tests), {@link #createPartitionFunction} returns {@code null}. The dispatcher
 * already treats a null partition function as "no sink configured" and
 * synthesizes SKIPPED completions, so the pipeline still runs end-to-end and
 * still records BatchOutcomes — it just moves no bytes.
 */
public final class SparkSinkBridge {

    private static final Logger log = LoggerFactory.getLogger(SparkSinkBridge.class);

    private static final String BRIDGE_CLASS =
            "com.xogtatech.artio.dr.spark.JavaCopyPartitionBridge";
    private static final String BRIDGE_METHOD = "createPartitionFunction";

    /**
     * Resolved once. {@code null} means the Spark copy engine is not on the
     * classpath; {@link #resolved} distinguishes that from "not yet looked up".
     */
    private static volatile Method bridgeMethod;
    private static volatile boolean resolved;

    private SparkSinkBridge() {}

    /**
     * Build the executor-side partition function for the configured copy sinks.
     *
     * @param sinkSpecs   one flat string map per sink, each carrying {@code name}
     *                    and {@code kind} alongside its sink-specific options
     * @param concurrency how many path-groups one partition may execute at once
     * @return the partition function, or {@code null} if there are no sinks or
     *         the Spark copy engine is unavailable
     */
    @SuppressWarnings("unchecked")
    public static FlatMapFunction<Iterator<List<CopyTask>>, CopyCompletion> createPartitionFunction(
            List<Map<String, String>> sinkSpecs, int concurrency) {

        if (sinkSpecs == null || sinkSpecs.isEmpty()) {
            return null;
        }
        Method m = resolveBridgeMethod();
        if (m == null) {
            return null;
        }
        try {
            return (FlatMapFunction<Iterator<List<CopyTask>>, CopyCompletion>)
                    m.invoke(null, sinkSpecs, concurrency);
        } catch (InvocationTargetException e) {
            // A sink misconfiguration (unknown kind, missing required option)
            // must fail loudly — silently copying nothing is the outcome DR
            // can least afford.
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new IllegalStateException(
                    "Failed to construct copy sinks from configuration: " + cause.getMessage(), cause);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("Copy engine bridge is not accessible", e);
        }
    }

    private static Method resolveBridgeMethod() {
        if (resolved) {
            return bridgeMethod;
        }
        synchronized (SparkSinkBridge.class) {
            if (resolved) {
                return bridgeMethod;
            }
            try {
                Class<?> bridge = Class.forName(BRIDGE_CLASS);
                bridgeMethod = bridge.getMethod(BRIDGE_METHOD, List.class, int.class);
                log.info("Spark copy engine detected — copy sinks will execute on Spark executors");
            } catch (ClassNotFoundException | NoSuchMethodException e) {
                bridgeMethod = null;
                log.warn("artio-dr-spark is not on the classpath ({}). The daemon will run " +
                         "control-plane-only: events flow through the pipeline and BatchOutcomes " +
                         "are recorded, but NO DATA IS COPIED. Add artio-dr-spark to the driver " +
                         "classpath to enable replication.", e.toString());
            }
            resolved = true;
            return bridgeMethod;
        }
    }
}
