/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.CopyTask;

import java.io.Serializable;

/**
 * Abstraction over the target of a copy operation.
 *
 * <p>Implementations execute a single {@link CopyTask} against a specific target
 * system (HDFS DR cluster, S3, ADLS, GCS, MinIO) and return a {@link CopyCompletion}
 * describing the outcome. All implementations must be:
 * <ul>
 *     <li><b>Serializable</b> — Spark ships sink instances to executors
 *     <li><b>Thread-safe</b> — Spark may invoke {@code execute} concurrently on the same sink
 *     <li><b>Idempotent</b> — retries and catch-up overlap must converge to the same final state
 * </ul>
 *
 * <p><b>Sink kinds planned</b> (Drop 5):
 * <ul>
 *     <li>{@code HdfsCopySink}    — traditional DR to a second HDFS cluster
 *     <li>{@code S3CopySink}      — AWS S3 (and S3-compatible: MinIO, Ceph, Wasabi)
 *     <li>{@code AzureCopySink}   — Azure Data Lake Storage Gen2
 *     <li>{@code GcsCopySink}     — Google Cloud Storage
 *     <li>{@code FanoutCopySink}  — composes multiple sinks for multi-target replication
 * </ul>
 *
 * <p>Sink construction is config-driven — one per target, instantiated once by the
 * daemon and shared across all Spark executors via the job's broadcast state.
 */
public interface CopySink extends Serializable, AutoCloseable {

    enum Kind { HDFS, S3, ADLS, GCS, FANOUT }

    Kind kind();

    /** Human-readable sink name for logs and metrics (e.g. "s3-artio-backup-prod"). */
    String name();

    /**
     * Compute the sink-specific target address for a given source HDFS path.
     *
     * <p>For an HDFS sink this may rewrite {@code hdfs://primary-nn/warehouse/...}
     * to {@code hdfs://dr-nn/warehouse/...}. For an S3 sink it maps the HDFS
     * path to an S3 key under the sink's configured bucket and prefix.
     */
    String resolveTarget(String srcHdfsPath);

    /**
     * Execute one copy task. Called by Spark executors.
     *
     * <p>Must not throw for normal failure modes — return a completion with
     * {@link CopyCompletion.Status#FAILED} and an error message instead. Only
     * non-recoverable programming errors should propagate as exceptions.
     */
    CopyCompletion execute(CopyTask task);

    @Override
    void close();
}
