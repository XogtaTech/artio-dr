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

import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A batch waits for any in-flight batch that touches the same DR path.
 *
 * <p>Emission is not single-threaded. The delay buffer emits on its dispatcher
 * thread while the catch-up coordinator emits straight into the dispatcher from
 * the leadership-transition thread, and the delay buffer is already running by
 * then — so live and catch-up batches overlap for the whole seed and replay.
 * Two batches touching one path must not execute at once: whichever writes last
 * decides the outcome, irrespective of txId.
 */
class PathCollisionGuardTest {

    private static final String HOT_PATH  = "/warehouse/sales.db/orders/hot.dat";
    private static final String COLD_PATH = "/warehouse/sales.db/orders/cold.dat";

    private BlockingSink        sink;
    private SparkCopyDispatcher dispatcher;

    /** Holds the first batch open inside the dispatcher until released. */
    private static final class BlockingSink extends DispatchTestDoubles.RecordingMetadataSink {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean  block   = new AtomicBoolean(true);
        @Override void onReplay() throws Exception {
            if (block.getAndSet(false)) {
                entered.countDown();
                release.await(10, TimeUnit.SECONDS);
            }
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        sink = new BlockingSink();
        SparkContextHolder holder = new SparkContextHolder(
                "test", "none", "client", 60_000L, java.util.Map.of());
        dispatcher = new SparkCopyDispatcher(
                holder, new DispatchTestDoubles.NoopStateStore(),
                new DispatchTestDoubles.NoopAuditWriter(), sink,
                List.of("test-sink"), 2, concurrency -> null);
        dispatcher.start();
    }

    @AfterEach
    void tearDown() { dispatcher.stop(); }

    /** One CLOSE plus an HMS event, so the batch both claims a path and reaches the sink. */
    private static List<CorrelatedEvent> batchFor(String path, long txId, long eventId) {
        return List.of(CorrelatedEvent.correlated(
                new HdfsEvent(txId, HdfsEvent.Type.CLOSE, path, null, 1024L, List.of(), Instant.now()),
                new HmsEvent(eventId, HmsEvent.Type.ADD_PARTITION,
                        "sales", "orders", null, "{}", Instant.now())));
    }

    private Thread emitInBackground(String path, long txId, long eventId, AtomicBoolean done) {
        Thread t = new Thread(() -> {
            try {
                dispatcher.emit("sales.orders", batchFor(path, txId, eventId));
                done.set(true);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        t.setDaemon(true);
        t.start();
        return t;
    }

    @Test
    void aBatchWaitsForAnInFlightBatchOnTheSamePath() throws Exception {
        AtomicBoolean firstDone  = new AtomicBoolean(false);
        AtomicBoolean secondDone = new AtomicBoolean(false);

        Thread first = emitInBackground(HOT_PATH, 10L, 1L, firstDone);
        assertThat(sink.entered.await(5, TimeUnit.SECONDS))
                .as("first batch should reach the sink and hold the path")
                .isTrue();

        Thread second = emitInBackground(HOT_PATH, 11L, 2L, secondDone);

        // The second batch touches the same path, so it must not proceed while
        // the first holds it.
        Thread.sleep(500);
        assertThat(secondDone)
                .as("competing batch on the same path must wait for the in-flight one")
                .isFalse();

        sink.release.countDown();
        first.join(10_000);
        second.join(10_000);

        assertThat(firstDone).isTrue();
        assertThat(secondDone).as("competing batch proceeds once the path is released").isTrue();
        assertThat(sink.replayed).hasSize(2);
    }

    @Test
    void batchesOnDifferentPathsDoNotWaitOnEachOther() throws Exception {
        AtomicBoolean firstDone  = new AtomicBoolean(false);
        AtomicBoolean secondDone = new AtomicBoolean(false);

        Thread first = emitInBackground(HOT_PATH, 10L, 1L, firstDone);
        assertThat(sink.entered.await(5, TimeUnit.SECONDS)).isTrue();

        // Disjoint path: this batch has no reason to wait, and must not — the
        // guard is per path precisely so unrelated work keeps flowing.
        Thread second = emitInBackground(COLD_PATH, 11L, 2L, secondDone);
        second.join(5_000);
        assertThat(secondDone)
                .as("a batch on a disjoint path must not be blocked by an in-flight batch")
                .isTrue();

        sink.release.countDown();
        first.join(10_000);
        assertThat(firstDone).isTrue();
    }
}
