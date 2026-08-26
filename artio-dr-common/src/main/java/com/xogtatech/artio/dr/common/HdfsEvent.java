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
 * Normalized HDFS Inotify event.
 *
 * <p>Artio DR translates the typed events from {@code DFSInotifyEventInputStream}
 * into this internal representation so that downstream components (correlator,
 * delay buffer, task writer, Spark executor) never depend directly on Hadoop's
 * event class hierarchy.
 *
 * <p>Event types mirror {@code org.apache.hadoop.hdfs.inotify.Event.EventType},
 * plus an internal UNKNOWN for forward compatibility.
 */
public final class HdfsEvent {

    public enum Type {
        /** New file or directory created. Not a replication trigger on its own. */
        CREATE,
        /** File write completed. Primary replication trigger. */
        CLOSE,
        /** File reopened for append. Ignored — wait for subsequent CLOSE. */
        APPEND,
        /** File or directory renamed. Must be correlated with HMS ALTER_TABLE. */
        RENAME,
        /** File or directory deleted. */
        UNLINK,
        /** Permission/ownership change. Replicated as a SET_ATTRS task. */
        METADATA,
        /** File truncated in place. Replicated by re-copying the shortened file. */
        TRUNCATE,
        /** Unknown event type from a newer Hadoop version. */
        UNKNOWN
    }

    private final long    txId;
    private final Type    type;
    private final String  path;            // primary path; source for RENAME
    private final String  destPath;        // destination for RENAME only
    private final long    fileSize;        // for CLOSE; -1 if unknown
    private final List<String> blockHosts; // for CLOSE; empty if unknown
    private final Instant timestamp;

    @JsonCreator
    public HdfsEvent(
            @JsonProperty("txId")        long txId,
            @JsonProperty("type")        Type type,
            @JsonProperty("path")        String path,
            @JsonProperty("destPath")    String destPath,
            @JsonProperty("fileSize")    long fileSize,
            @JsonProperty("blockHosts")  List<String> blockHosts,
            @JsonProperty("timestamp")   Instant timestamp) {
        this.txId       = txId;
        this.type       = Objects.requireNonNull(type, "type");
        this.path       = path;
        this.destPath   = destPath;
        this.fileSize   = fileSize;
        this.blockHosts = blockHosts == null ? List.of() : List.copyOf(blockHosts);
        this.timestamp  = timestamp == null ? Instant.now() : timestamp;
    }

    public long    getTxId()       { return txId; }
    public Type    getType()       { return type; }
    public String  getPath()       { return path; }
    public String  getDestPath()   { return destPath; }
    public long    getFileSize()   { return fileSize; }
    public List<String> getBlockHosts() { return blockHosts; }
    public Instant getTimestamp()  { return timestamp; }

    /**
     * True for event types that should be replicated. APPEND is filtered because
     * the file is still open; we wait for the subsequent CLOSE. TRUNCATE is
     * replicable — it maps to a re-copy of the shortened file.
     */
    public boolean isReplicable() {
        return switch (type) {
            case CREATE, CLOSE, RENAME, UNLINK, METADATA, TRUNCATE -> true;
            case APPEND, UNKNOWN                                   -> false;
        };
    }

    @Override
    public String toString() {
        return "HdfsEvent{txId=" + txId + ", type=" + type
             + ", path=" + path
             + (destPath != null ? ", dest=" + destPath : "")
             + "}";
    }
}
