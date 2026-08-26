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
import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The batch is an HMS event's data dependency.
 *
 * <p>HMS commit is the last step of a write job — Hive and Spark land every data
 * file before touching the metastore — so an HMS event's data is, by
 * construction, the copies in its own batch plus those in batches already
 * completed. Batches dispatch serially and a path group flushes on its oldest
 * event, so a later-arriving HMS event is never in an earlier batch than its
 * data. Gating replay on the batch outcome is therefore sufficient; no per-file
 * correlation is required.
 *
 * <p>What must not happen: publishing metadata for a table whose files failed to
 * copy in the same batch. DR would then advertise a table pointing at data that
 * is not there.
 */
class MetadataBatchDependencyTest {

    private DispatchTestDoubles.RecordingMetadataSink sink;
    private SparkCopyDispatcher   dispatcher;

    @BeforeEach
    void setUp() {
        sink = new DispatchTestDoubles.RecordingMetadataSink();
        SparkContextHolder holder = new SparkContextHolder(
                "test", "none", "client", 60_000L, java.util.Map.of());
        dispatcher = new SparkCopyDispatcher(
                holder, new DispatchTestDoubles.NoopStateStore(),
                new DispatchTestDoubles.NoopAuditWriter(), sink,
                List.of("test-sink"), 2, concurrency -> null);
    }

    private static HmsEvent addPartition(long eventId) {
        return new HmsEvent(eventId, HmsEvent.Type.ADD_PARTITION,
                "sales", "orders", "dt=2026-08-24", "{}", Instant.now());
    }

    private static CopyCompletion completion(long txId, CopyCompletion.Status status) {
        return new CopyCompletion(txId, status, "HDFS",
                "hdfs://dr-nn:8020/warehouse/sales.db/orders/f.dat",
                status == CopyCompletion.Status.OK ? 1024L : 0L,
                null, status == CopyCompletion.Status.FAILED ? "copy failed" : null,
                Instant.now());
    }

    @Test
    void hmsOnlyEventIsNotReplayedWhenACopyInItsBatchFailed() {
        List<CorrelatedEvent> events = List.of(
                CorrelatedEvent.hdfsOnly(new HdfsEvent(
                        10L, HdfsEvent.Type.CLOSE,
                        "/warehouse/sales.db/orders/dt=2026-08-24/f.dat",
                        null, 1024L, List.of(), Instant.now())),
                CorrelatedEvent.hmsOnly(addPartition(99L)));

        dispatcher.replayMetadataSafely(events, List.of(
                completion(10L, CopyCompletion.Status.FAILED)));

        assertThat(sink.replayed)
                .as("metadata must not be published while its batch has a failed copy")
                .isEmpty();
    }

    @Test
    void hmsOnlyEventIsReplayedWhenEveryCopyInItsBatchSucceeded() {
        List<CorrelatedEvent> events = List.of(
                CorrelatedEvent.hdfsOnly(new HdfsEvent(
                        10L, HdfsEvent.Type.CLOSE,
                        "/warehouse/sales.db/orders/dt=2026-08-24/f.dat",
                        null, 1024L, List.of(), Instant.now())),
                CorrelatedEvent.hmsOnly(addPartition(99L)));

        dispatcher.replayMetadataSafely(events, List.of(
                completion(10L, CopyCompletion.Status.OK)));

        assertThat(sink.replayed).extracting(HmsEvent::getEventId).containsExactly(99L);
    }

    @Test
    void hmsOnlyEventIsReplayedWhenTheBatchCarriedNoCopiesAtAll() {
        // A pure metadata change — ALTER TABLE with no file movement. Nothing
        // failed because nothing was attempted, so replay must proceed.
        List<CorrelatedEvent> events = List.of(CorrelatedEvent.hmsOnly(
                new HmsEvent(7L, HmsEvent.Type.ALTER_TABLE,
                        "sales", "orders", null, "{}", Instant.now())));

        dispatcher.replayMetadataSafely(events, List.of());

        assertThat(sink.replayed).extracting(HmsEvent::getEventId).containsExactly(7L);
    }

    @Test
    void aSkippedCopyDoesNotBlockReplay() {
        // SKIPPED is control-plane-only mode, not a failure: no data was meant
        // to move, so metadata is not referencing anything absent.
        List<CorrelatedEvent> events = List.of(
                CorrelatedEvent.hdfsOnly(new HdfsEvent(
                        10L, HdfsEvent.Type.CLOSE,
                        "/warehouse/sales.db/orders/dt=2026-08-24/f.dat",
                        null, 1024L, List.of(), Instant.now())),
                CorrelatedEvent.hmsOnly(addPartition(99L)));

        dispatcher.replayMetadataSafely(events, List.of(
                completion(10L, CopyCompletion.Status.SKIPPED)));

        assertThat(sink.replayed).extracting(HmsEvent::getEventId).containsExactly(99L);
    }
}
