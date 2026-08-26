/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.common;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Objects;

/**
 * A single file-level copy operation destined for a {@code CopySink}.
 *
 * <p>This is the unit exchanged between the daemon (producer) and the Spark
 * copy engine (consumer) via the HDFS task queue directory. It is intentionally
 * sink-agnostic — the same task can be executed against an HDFS target, S3,
 * ADLS, GCS, or any other sink implementation.
 *
 * <p>Sink-specific target addressing (e.g. {@code s3://bucket/key} vs
 * {@code hdfs://nn/path}) is computed by the sink at execution time from
 * {@code srcPath} using the sink's configured target-prefix rewrite rule. This
 * keeps the task queue target-agnostic.
 */
public final class CopyTask implements java.io.Serializable {

    /** Spark ships CopyTasks to executors via sc.parallelize(). */
    private static final long serialVersionUID = 1L;

    public enum Op {
        /** Copy a file from source to target. */
        COPY,
        /** Delete a file on target. Maps to HDFS UNLINK. */
        DELETE,
        /** Create a directory on target. Maps to HDFS MKDIR / CREATE on directory. */
        MKDIR,
        /** Rename/move on target. */
        RENAME,
        /**
         * Re-stamp permissions/ownership/times from the source path onto the
         * target path. Maps to HDFS METADATA events. The executor reads the
         * CURRENT source attributes at execution time (not event time) —
         * attribute changes are naturally convergent, so last-writer-wins is
         * correct.
         */
        SET_ATTRS,
        /**
         * Synchronize an entire subtree (or single file) from source to
         * target. Emitted by the translator for renames that move data INTO
         * the replicated scope — the destination may be a directory whose
         * contents never existed on DR, and a plain COPY of a directory
         * path is meaningless. Expanded on the CONTROL PLANE (dispatcher)
         * into per-file COPY tasks via a recursive source listing before
         * Spark dispatch; per-file tasks then flow through the
         * PathSequencer, so later live CLOSE events on the same files
         * order correctly behind the sync (no rename-then-modify race).
         */
        SUBTREE_SYNC
    }

    private final long         txId;
    private final Op           op;
    private final String       srcPath;      // source HDFS path; null for MKDIR-only cases
    private final String       dstPath;      // destination for RENAME; null otherwise
    private final long         fileSize;     // COPY only; -1 otherwise
    private final List<String> blockHosts;   // locality hints for Spark; may be empty
    private final String       canonicalTablePath;  // e.g. "sales.orders/dt=2026-04-16"
    private final String       databaseName;
    private final String       tableName;
    private final String       partitionSpec;       // null for table-level ops

    @JsonCreator
    public CopyTask(
            @JsonProperty("txId")               long txId,
            @JsonProperty("op")                 Op op,
            @JsonProperty("srcPath")            String srcPath,
            @JsonProperty("dstPath")            String dstPath,
            @JsonProperty("fileSize")           long fileSize,
            @JsonProperty("blockHosts")         List<String> blockHosts,
            @JsonProperty("canonicalTablePath") String canonicalTablePath,
            @JsonProperty("databaseName")       String databaseName,
            @JsonProperty("tableName")          String tableName,
            @JsonProperty("partitionSpec")      String partitionSpec) {
        this.txId              = txId;
        this.op                = Objects.requireNonNull(op, "op");
        this.srcPath           = srcPath;
        this.dstPath           = dstPath;
        this.fileSize          = fileSize;
        this.blockHosts        = blockHosts == null ? List.of() : List.copyOf(blockHosts);
        this.canonicalTablePath= canonicalTablePath;
        this.databaseName      = databaseName;
        this.tableName         = tableName;
        this.partitionSpec     = partitionSpec;
    }

    public long         getTxId()               { return txId; }
    public Op           getOp()                 { return op; }
    public String       getSrcPath()            { return srcPath; }
    public String       getDstPath()            { return dstPath; }
    public long         getFileSize()           { return fileSize; }
    public List<String> getBlockHosts()         { return blockHosts; }
    public String       getCanonicalTablePath() { return canonicalTablePath; }
    public String       getDatabaseName()       { return databaseName; }
    public String       getTableName()          { return tableName; }
    public String       getPartitionSpec()      { return partitionSpec; }

    /**
     * The target path this task mutates — the unit of ordering for dispatch.
     *
     * <p>Two tasks sharing a routing key must never execute concurrently: they
     * write the same path on the DR side, and whichever finishes last decides
     * the outcome regardless of txId. An overwrite on the source is the common
     * case — HDFS records it as {@code OP_DELETE} of the clobbered target
     * followed by {@code OP_RENAME} of the staged file into its place, which
     * translates to a DELETE and a COPY on one path. Run concurrently, a DELETE
     * that lands after its COPY silently removes freshly replicated data.
     *
     * <p>{@link Op#RENAME} keys on its destination, the path it creates. Its
     * source-side removal is therefore not serialized against other tasks on
     * that source path; a rename whose source is concurrently deleted fails
     * loudly rather than losing data silently, which is the acceptable half of
     * the trade.
     */
    public String routingKey() {
        if (op == Op.RENAME && dstPath != null) return dstPath;
        return srcPath != null ? srcPath : dstPath;
    }

    @Override
    public String toString() {
        return "CopyTask{" + op + " tx=" + txId
             + (srcPath != null ? ", src=" + srcPath : "")
             + (dstPath != null ? ", dst=" + dstPath : "")
             + "}";
    }
}
