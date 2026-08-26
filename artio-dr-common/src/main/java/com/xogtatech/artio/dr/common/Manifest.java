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

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Self-describing manifest emitted by a {@code ManifestMetadataSink} alongside
 * object-store copy operations.
 *
 * <p>Produced once per Spark micro-batch. Contains the full list of files copied
 * (or deleted, or renamed) in that batch, plus the source/target cluster
 * addressing and txId range. The manifest is what makes an object-store copy
 * self-describing and restorable — without it, a bucket of parquet files is just
 * a bucket of parquet files.
 *
 * <p>Manifest is signed with its own SHA-256 checksum (hash of all file entry
 * SHA-256s in sorted path order, plus metadata) to enable integrity verification
 * during restore. This matches the pattern in the xogtatech ADLS Gen2 copy
 * utility — the manifest is the atomic signal of batch completeness.
 *
 * <p>Versioning: {@code schemaVersion} allows the format to evolve without
 * breaking older restore tools. Current version is 1. Any forward-compatible
 * change bumps the version.
 */
public final class Manifest {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    public enum FileOp { COPY, DELETE, RENAME, MKDIR }

    public static final class FileEntry {
        public final long    txId;
        public final FileOp  op;
        public final String  srcPath;        // HDFS source; null for DELETE/MKDIR on target
        public final String  targetAddress;  // e.g. s3://bucket/key
        public final long    size;           // bytes; 0 for DELETE/MKDIR
        public final String  sha256;         // hex; null for DELETE/MKDIR
        public final String  srcOwner;
        public final String  srcPerms;
        public final Instant srcMtime;
        public final String  database;
        public final String  table;
        public final String  partitionSpec;  // null if not partitioned

        @JsonCreator
        public FileEntry(
                @JsonProperty("txId")          long txId,
                @JsonProperty("op")            FileOp op,
                @JsonProperty("srcPath")       String srcPath,
                @JsonProperty("targetAddress") String targetAddress,
                @JsonProperty("size")          long size,
                @JsonProperty("sha256")        String sha256,
                @JsonProperty("srcOwner")      String srcOwner,
                @JsonProperty("srcPerms")      String srcPerms,
                @JsonProperty("srcMtime")      Instant srcMtime,
                @JsonProperty("database")      String database,
                @JsonProperty("table")         String table,
                @JsonProperty("partitionSpec") String partitionSpec) {
            this.txId          = txId;
            this.op            = Objects.requireNonNull(op);
            this.srcPath       = srcPath;
            this.targetAddress = targetAddress;
            this.size          = size;
            this.sha256        = sha256;
            this.srcOwner      = srcOwner;
            this.srcPerms      = srcPerms;
            this.srcMtime      = srcMtime;
            this.database      = database;
            this.table         = table;
            this.partitionSpec = partitionSpec;
        }
    }

    public static final class TxIdRange {
        public final long from;
        public final long to;

        @JsonCreator
        public TxIdRange(@JsonProperty("from") long from, @JsonProperty("to") long to) {
            this.from = from;
            this.to   = to;
        }
    }

    // ── Envelope ───────────────────────────────────────────────────────────

    public final int             schemaVersion;
    public final String          manifestId;         // e.g. "m-20260416-143022-0001"
    public final String          batchId;            // correlates with Spark micro-batch
    public final String          sourceCluster;      // logical name, e.g. "primary-prod"
    public final String          sourceNamespace;    // e.g. "hdfs://primary-nn:8020"
    public final String          targetRoot;         // e.g. "s3://artio-backup-prod"
    public final TxIdRange       txIdRange;
    public final Instant         emittedAt;
    public final List<FileEntry> files;
    public final String          manifestSha256;     // hash-of-hashes of file entries

    @JsonCreator
    public Manifest(
            @JsonProperty("schemaVersion")   int schemaVersion,
            @JsonProperty("manifestId")      String manifestId,
            @JsonProperty("batchId")         String batchId,
            @JsonProperty("sourceCluster")   String sourceCluster,
            @JsonProperty("sourceNamespace") String sourceNamespace,
            @JsonProperty("targetRoot")      String targetRoot,
            @JsonProperty("txIdRange")       TxIdRange txIdRange,
            @JsonProperty("emittedAt")       Instant emittedAt,
            @JsonProperty("files")           List<FileEntry> files,
            @JsonProperty("manifestSha256")  String manifestSha256) {
        this.schemaVersion   = schemaVersion;
        this.manifestId      = Objects.requireNonNull(manifestId);
        this.batchId         = batchId;
        this.sourceCluster   = sourceCluster;
        this.sourceNamespace = sourceNamespace;
        this.targetRoot      = targetRoot;
        this.txIdRange       = txIdRange;
        this.emittedAt       = emittedAt == null ? Instant.now() : emittedAt;
        this.files           = files == null ? List.of() : List.copyOf(files);
        this.manifestSha256  = manifestSha256;
    }
}
