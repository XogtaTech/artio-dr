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
import java.util.Objects;

/**
 * Completion record written by a {@code CopySink} after executing a {@link CopyTask}.
 *
 * <p>Written to the HDFS completion directory by the Spark copy engine and read
 * by the daemon's {@code CompletionReader} to:
 * <ul>
 *     <li>Advance the per-path state machine from {@code COPYING} to {@code COPY_DONE}
 *     <li>Release the HMS replay gate for the corresponding table
 *     <li>Feed the manifest emitter (for object-store targets)
 *     <li>Advance observability metrics
 * </ul>
 *
 * <p>Contains everything needed to make the copy auditable and the manifest
 * self-describing: the target key / path, the byte checksum (computed by the
 * sink during transfer), and the actual bytes transferred.
 */
public final class CopyCompletion implements java.io.Serializable {

    /** Spark returns CopyCompletions from executors via collect(). */
    private static final long serialVersionUID = 1L;

    public enum Status { OK, FAILED, SKIPPED }

    private final long    txId;
    private final Status  status;
    private final String  sinkKind;      // "HDFS", "S3", "ADLS", "GCS", ...
    private final String  targetAddress; // e.g. "s3://bucket/key" or "hdfs://dr-nn/path"
    private final long    bytesTransferred;
    private final String  sha256;        // base64 or hex; sink-defined
    private final String  errorMessage;  // null on OK
    private final Instant completedAt;

    @JsonCreator
    public CopyCompletion(
            @JsonProperty("txId")             long txId,
            @JsonProperty("status")           Status status,
            @JsonProperty("sinkKind")         String sinkKind,
            @JsonProperty("targetAddress")    String targetAddress,
            @JsonProperty("bytesTransferred") long bytesTransferred,
            @JsonProperty("sha256")           String sha256,
            @JsonProperty("errorMessage")     String errorMessage,
            @JsonProperty("completedAt")      Instant completedAt) {
        this.txId             = txId;
        this.status           = Objects.requireNonNull(status, "status");
        this.sinkKind         = sinkKind;
        this.targetAddress    = targetAddress;
        this.bytesTransferred = bytesTransferred;
        this.sha256           = sha256;
        this.errorMessage     = errorMessage;
        this.completedAt      = completedAt == null ? Instant.now() : completedAt;
    }

    public long    getTxId()             { return txId; }
    public Status  getStatus()           { return status; }
    public String  getSinkKind()         { return sinkKind; }
    public String  getTargetAddress()    { return targetAddress; }
    public long    getBytesTransferred() { return bytesTransferred; }
    public String  getSha256()           { return sha256; }
    public String  getErrorMessage()     { return errorMessage; }
    public Instant getCompletedAt()      { return completedAt; }
}
