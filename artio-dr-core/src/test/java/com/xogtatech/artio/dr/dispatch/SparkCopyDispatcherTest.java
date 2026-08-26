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

import com.xogtatech.artio.dr.audit.AuditWriter;
import com.xogtatech.artio.dr.common.BatchOutcome;
import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the SparkCopyDispatcher in control-plane-only mode — no actual Spark
 * involved. Uses a null partition factory and verifies:
 *   - Correct BatchOutcome construction
 *   - ZK inflight is marked before dispatch and cleared after
 *   - Audit writer receives outcomes
 *   - Orphan reconciliation on start
 */
class SparkCopyDispatcherTest {

    private RecordingAuditWriter audit;
    private InMemoryStateStore   stateStore;
    private SparkContextHolder   sparkHolder;
    private SparkCopyDispatcher  dispatcher;

    @BeforeEach
    void setUp() throws Exception {
        audit       = new RecordingAuditWriter();
        stateStore  = new InMemoryStateStore();
        stateStore.start();
        sparkHolder = new SparkContextHolder(
                "artio-dr-test", "none", "client", 60_000L, java.util.Map.of());
        sparkHolder.start();

        dispatcher = new SparkCopyDispatcher(
                sparkHolder, stateStore, audit,
                List.of("test-sink"),
                /* partitionConcurrency */ 2,
                concurrency -> null);   // null factory => control-plane-only mode
        dispatcher.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (dispatcher  != null) dispatcher.stop();
        if (sparkHolder != null) sparkHolder.stop();
        if (stateStore  != null) stateStore.close();
    }

    @Test
    void emittingPathGroupProducesBatchOutcomeAndClearsInflight() throws Exception {
        List<CorrelatedEvent> events = List.of(
                closeEvent(100, "sales", "orders", "dt=2026-04-16", "/warehouse/sales.db/orders/dt=2026-04-16/f.parq"),
                closeEvent(101, "sales", "orders", "dt=2026-04-16", "/warehouse/sales.db/orders/dt=2026-04-16/g.parq"));

        dispatcher.emit("sales.orders/dt=2026-04-16", events);

        assertThat(audit.captured).hasSize(1);
        BatchOutcome o = audit.captured.get(0);
        assertThat(o.getCanonicalPath()).isEqualTo("sales.orders/dt=2026-04-16");
        assertThat(o.getFirstTxId()).isEqualTo(100L);
        assertThat(o.getLastTxId()).isEqualTo(101L);
        assertThat(o.getTaskCount()).isEqualTo(2);
        // Control-plane-only mode produces SKIPPED completions, so aggregate status is OK
        // (zero FAILED count). This is an explicit, tested design choice.
        assertThat(o.getStatus()).isEqualTo(BatchOutcome.Status.OK);
        assertThat(o.getSinkNames()).containsExactly("test-sink");

        // Inflight cleared after successful completion
        assertThat(stateStore.readInflightBatchIds()).isEmpty();
    }

    @Test
    void metadataOnlyEventsProduceNoBatch() throws Exception {
        // An HMS_ONLY event emits with no HDFS event — translator returns no task
        HmsEvent hmsOnly = new HmsEvent(200L, HmsEvent.Type.ALTER_TABLE,
                "db", "t", null, "{}", Instant.now());
        List<CorrelatedEvent> events = List.of(CorrelatedEvent.hmsOnly(hmsOnly));

        dispatcher.emit("db.t", events);

        // No copy tasks → no audit record written
        assertThat(audit.captured).isEmpty();
    }

    @Test
    void orphanedInflightOnStartIsRecordedAsFailedAndCleared() throws Exception {
        // Simulate: a previous daemon crashed mid-dispatch — inflight entry left behind
        dispatcher.stop();
        stateStore.markInflight("b-orphaned-xyz", "sales.orders/dt=old", 500L, 505L);

        // Create a fresh dispatcher — start() should reconcile
        RecordingAuditWriter freshAudit = new RecordingAuditWriter();
        SparkCopyDispatcher fresh = new SparkCopyDispatcher(
                sparkHolder, stateStore, freshAudit,
                List.of("test-sink"), 2, concurrency -> null);
        fresh.start();
        try {
            // Give reconciliation a moment (runs on start synchronously, but be safe)
            Thread.sleep(100);

            // Orphan should now be recorded as FAILED in audit + cleared from ZK
            assertThat(freshAudit.captured).hasSize(1);
            BatchOutcome o = freshAudit.captured.get(0);
            assertThat(o.getBatchId()).isEqualTo("b-orphaned-xyz");
            assertThat(o.getStatus()).isEqualTo(BatchOutcome.Status.FAILED);
            assertThat(o.getFailureSample()).contains("Orphaned");

            assertThat(stateStore.readInflightBatchIds()).doesNotContain("b-orphaned-xyz");
        } finally {
            fresh.stop();
        }
    }

    // ── Test helpers ───────────────────────────────────────────────────────

    private static CorrelatedEvent closeEvent(long txId, String db, String table,
                                               String partSpec, String path) {
        HdfsEvent h = new HdfsEvent(txId, HdfsEvent.Type.CLOSE, path, null,
                1024L, List.of(), Instant.now());
        HmsEvent m = new HmsEvent(txId + 1_000_000, HmsEvent.Type.ADD_PARTITION,
                db, table, partSpec, "{}", Instant.now());
        return CorrelatedEvent.correlated(h, m);
    }

    /** Minimal recording AuditWriter. */
    private static final class RecordingAuditWriter implements AuditWriter {
        final List<BatchOutcome> captured = new CopyOnWriteArrayList<>();

        @Override public String name() { return "RecordingAuditWriter"; }
        @Override public void start() {}
        @Override public void stop() {}

        @Override
        public void write(BatchOutcome outcome) {
            captured.add(outcome);
        }

        @Override public long getQueueDepth() { return 0; }
        @Override public long getRowsWrittenTotal() { return captured.size(); }
        @Override public long getRowsDroppedTotal() { return 0; }
        @Override public long getFlushFailuresTotal() { return 0; }
        @Override public long getLastSuccessfulFlushEpochMs() { return 0; }
        @Override public boolean isDbHealthy() { return true; }
    }

    /**
     * In-memory StateStore for dispatcher tests. Covers only the methods
     * SparkCopyDispatcher exercises — inflight tracking and state-store
     * lifecycle. Returns benign defaults for everything else.
     */
    private static final class InMemoryStateStore implements StateStore {
        private final java.util.Map<String, byte[]> inflight = new ConcurrentHashMap<>();

        @Override public void start() {}
        @Override public Watermarks readWatermarks() { return Watermarks.uninitialized(); }
        @Override public void writeWatermarks(Watermarks w) {}
        @Override public DaemonPhase readPhase() { return DaemonPhase.LIVE; }
        @Override public void writePhase(DaemonPhase phase) {}
        @Override public String readSparkAppId() { return null; }
        @Override public void writeSparkAppId(String appId) {}
        @Override public void clearSparkAppId() {}
        @Override public boolean isAcidExcluded(String db, String t) { return false; }
        @Override public void markAcidExcluded(String db, String t) {}
        @Override public int countAcidExcluded() { return 0; }

        @Override public void markInflight(String batchId, String path, long first, long last) {
            inflight.put(batchId, new byte[0]);
        }
        @Override public void clearInflight(String batchId) {
            inflight.remove(batchId);
        }
        @Override public Set<String> readInflightBatchIds() {
            return new HashSet<>(inflight.keySet());
        }
        @Override public void close() {}
    }
}
