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
import com.xogtatech.artio.dr.common.HmsEvent;

import java.util.List;

/**
 * Abstraction over metadata sync target.
 *
 * <p>Runs in parallel with {@link CopySink}. Data files and metadata are
 * tracked separately because they may land on different systems:
 *
 * <table border="1">
 *   <caption>Sink pairing examples</caption>
 *   <tr><th>Use case</th><th>CopySink</th><th>MetadataSink</th></tr>
 *   <tr><td>Traditional HDFS DR</td>     <td>HdfsCopySink</td>   <td>HmsMetadataSink</td></tr>
 *   <tr><td>S3 cold backup</td>          <td>S3CopySink</td>     <td>ManifestMetadataSink</td></tr>
 *   <tr><td>AWS lakehouse restore path</td><td>S3CopySink</td>   <td>GlueMetadataSink</td></tr>
 *   <tr><td>Hybrid HDFS + S3 backup</td> <td>FanoutCopySink</td> <td>Composite (HMS + Manifest)</td></tr>
 * </table>
 *
 * <p><b>Implementations planned</b> (Drop 7):
 * <ul>
 *     <li>{@code HmsMetadataSink}      — Thrift replay to DR HMS with path rewriting
 *     <li>{@code ManifestMetadataSink} — JSON manifest emission to object store
 *     <li>{@code GlueMetadataSink}     — AWS Glue catalog (optional)
 * </ul>
 *
 * <p><b>Ordering guarantee</b>: metadata sync NEVER happens before the
 * corresponding data copy is confirmed complete. The daemon's completion reader
 * gates {@link #replay} on matching {@link CopyCompletion} records.
 */
public interface MetadataSink extends AutoCloseable {

    enum Kind { HMS, MANIFEST, GLUE, COMPOSITE }

    Kind kind();

    String name();

    /**
     * Replay a metadata mutation. Called by the daemon (control plane), not by
     * Spark executors.
     *
     * <p>For an HMS sink this invokes Thrift APIs against the DR HMS. For a
     * manifest sink this appends to an in-progress manifest file and rotates
     * when the batch is complete. Implementations must be idempotent so that
     * restart and replay do not cause divergence.
     *
     * @param event          the HMS event driving the metadata change
     * @param relatedCopies  completion records for the data files associated with
     *                       this metadata event; may be empty for schema-only
     *                       mutations (ALTER TABLE without file movement)
     */
    void replay(HmsEvent event, List<CopyCompletion> relatedCopies) throws Exception;

    @Override
    void close();
}
