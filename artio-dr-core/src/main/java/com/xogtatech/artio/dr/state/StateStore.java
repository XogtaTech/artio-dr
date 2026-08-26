/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.state;

import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.Watermarks;

/**
 * Durable state store for the Artio DR daemon.
 *
 * <p>All state that must survive daemon restart or failover is persisted here:
 * <ul>
 *     <li>{@link Watermarks}       — HDFS txId and HMS eventId watermarks
 *     <li>{@link DaemonPhase}      — current catch-up / LIVE phase
 *     <li>Spark YARN application ID — survives daemon restart so new leader can adopt
 *     <li>ACID-excluded table list  — detected ACID tables that are skipped
 * </ul>
 *
 * <p>The default implementation is {@link ZkStateStore}, backed by ZooKeeper.
 * Both edge nodes (active and passive) connect to the same ZK ensemble and share
 * the same state, enabling zero-state-migration failover.
 *
 * <p>Thread-safety: implementations must be safe for concurrent reads and writes
 * from multiple daemon threads.
 */
public interface StateStore extends AutoCloseable {

    /** Initialize the store (create ZK paths if absent). Idempotent. */
    void start() throws Exception;

    // ── Watermarks ─────────────────────────────────────────────────────────

    Watermarks readWatermarks() throws Exception;

    void writeWatermarks(Watermarks watermarks) throws Exception;

    /**
     * Atomically advance the HDFS txId watermark. Monotonic: a value lower than
     * or equal to the persisted txId is ignored (returns the current watermarks
     * unchanged). Implementations must serialize the read-modify-write so the
     * HDFS and HMS poller threads cannot lose each other's updates.
     */
    default Watermarks advanceHdfsTxId(long newTxId) throws Exception {
        Watermarks w = readWatermarks();
        if (newTxId <= w.getLastHdfsTxId()) return w;
        writeWatermarks(w.withHdfsTxId(newTxId));
        return w;
    }

    /**
     * Atomically advance the HMS eventId watermark. Monotonic, same contract as
     * {@link #advanceHdfsTxId}.
     */
    default Watermarks advanceHmsEventId(long newEventId) throws Exception {
        Watermarks w = readWatermarks();
        if (newEventId <= w.getLastHmsEventId()) return w;
        writeWatermarks(w.withHmsEventId(newEventId));
        return w;
    }

    // ── Daemon phase ───────────────────────────────────────────────────────

    DaemonPhase readPhase() throws Exception;

    void writePhase(DaemonPhase phase) throws Exception;

    // ── Spark job ownership ────────────────────────────────────────────────

    /** Returns the currently tracked Spark YARN application ID, or null if none. */
    String readSparkAppId() throws Exception;

    void writeSparkAppId(String appId) throws Exception;

    void clearSparkAppId() throws Exception;

    // ── ACID exclusion list ────────────────────────────────────────────────

    /** Returns {@code true} if this table has been detected as ACID and excluded. */
    boolean isAcidExcluded(String database, String table) throws Exception;

    /** Marks a table as ACID-excluded. Idempotent. */
    void markAcidExcluded(String database, String table) throws Exception;

    /** Returns total count of ACID-excluded tables (used by metrics). */
    int countAcidExcluded() throws Exception;

    // ── In-flight batch tracking ───────────────────────────────────────────

    /**
     * Records a batch as in-flight before the daemon calls {@code sc.parallelize().collect()}.
     *
     * <p>The recorded entry serves one purpose: crash recovery. If the daemon
     * dies or loses leadership mid-dispatch, the new active daemon reads the
     * in-flight set on start, finds any unfinished batch, and re-dispatches it
     * (idempotent on the sink side — COPY uses overwrite, DELETE/MKDIR tolerate
     * already-gone, RENAME is fine to retry).
     *
     * <p>The payload is intentionally small: just the batch identifier and the
     * txId range. Full task list is re-derived from the DelayBuffer on recovery —
     * but since the DelayBuffer state is in-memory, the recovery path uses a
     * safer strategy: mark the batch as FAILED in audit, rely on the
     * HDFS-level catch-up mechanism to catch any missed events.
     */
    void markInflight(String batchId, String canonicalPath, long firstTxId, long lastTxId) throws Exception;

    /** Clears an in-flight entry on normal batch completion. */
    void clearInflight(String batchId) throws Exception;

    /** Returns the set of batchIds that were in-flight at last shutdown/crash. */
    java.util.Set<String> readInflightBatchIds() throws Exception;

    @Override
    void close();
}
