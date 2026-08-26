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

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Aggregate outcome of one dispatched batch of copy tasks.
 *
 * <p>This is the unit the audit subsystem records — one row per batch in
 * {@code artio_dr.batches}. The one-row-per-batch design keeps audit volume
 * tractable even at very large cluster scales:
 *
 * <ul>
 *     <li>Healthy operation: a compact ~150-byte row with {@code failedTxIds} null
 *     <li>Transient failures: same row shape, a small JSON array of failed txIds
 *     <li>Systemic failures: row carries a spill-file path to per-task detail
 *         written separately to HDFS (see {@code FailureSpillWriter})
 * </ul>
 *
 * <p>Constructed on the daemon after {@code collect()} returns from the Spark
 * dispatch. Immutable — passed to audit subsystem fire-and-forget.
 */
public final class BatchOutcome {

    public enum Status { OK, PARTIAL, FAILED }

    private final String       batchId;
    private final String       canonicalPath;
    private final long         firstTxId;
    private final long         lastTxId;
    private final int          taskCount;
    private final Instant      dispatchedAt;
    private final Instant      completedAt;
    private final long         durationMs;
    private final Status       status;
    private final List<String> sinkNames;     // sorted, unique
    private final long         totalBytes;
    private final List<Long>   failedTxIds;   // empty for OK; all txIds when FAILED
    private final String       failureSample; // representative error; null for OK
    private final String       spillPath;     // HDFS path to JSONL detail; null normally

    public BatchOutcome(
            String       batchId,
            String       canonicalPath,
            long         firstTxId,
            long         lastTxId,
            int          taskCount,
            Instant      dispatchedAt,
            Instant      completedAt,
            Status       status,
            List<String> sinkNames,
            long         totalBytes,
            List<Long>   failedTxIds,
            String       failureSample,
            String       spillPath) {
        this.batchId       = Objects.requireNonNull(batchId);
        this.canonicalPath = Objects.requireNonNull(canonicalPath);
        this.firstTxId     = firstTxId;
        this.lastTxId      = lastTxId;
        this.taskCount     = taskCount;
        this.dispatchedAt  = Objects.requireNonNull(dispatchedAt);
        this.completedAt   = Objects.requireNonNull(completedAt);
        this.durationMs    = Math.max(0, completedAt.toEpochMilli() - dispatchedAt.toEpochMilli());
        this.status        = Objects.requireNonNull(status);
        this.sinkNames     = sinkNames    == null ? List.of() : List.copyOf(sinkNames);
        this.totalBytes    = totalBytes;
        this.failedTxIds   = failedTxIds  == null ? Collections.emptyList() : List.copyOf(failedTxIds);
        this.failureSample = failureSample;
        this.spillPath     = spillPath;
    }

    public String       getBatchId()       { return batchId; }
    public String       getCanonicalPath() { return canonicalPath; }
    public long         getFirstTxId()     { return firstTxId; }
    public long         getLastTxId()      { return lastTxId; }
    public int          getTaskCount()     { return taskCount; }
    public Instant      getDispatchedAt()  { return dispatchedAt; }
    public Instant      getCompletedAt()   { return completedAt; }
    public long         getDurationMs()    { return durationMs; }
    public Status       getStatus()        { return status; }
    public List<String> getSinkNames()     { return sinkNames; }
    public long         getTotalBytes()    { return totalBytes; }
    public List<Long>   getFailedTxIds()   { return failedTxIds; }
    public String       getFailureSample() { return failureSample; }
    public String       getSpillPath()     { return spillPath; }

    @Override
    public String toString() {
        return "BatchOutcome{" + batchId + " " + status
             + " " + taskCount + " tasks"
             + (failedTxIds.isEmpty() ? "" : " " + failedTxIds.size() + " failed")
             + "}";
    }
}
