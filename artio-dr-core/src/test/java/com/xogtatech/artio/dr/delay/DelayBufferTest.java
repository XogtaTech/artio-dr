/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.delay;

import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link DelayBuffer}. Uses short delay windows to keep the suite
 * fast. Real-time behaviour is verified via {@code Awaitility} waits rather
 * than fixed {@code Thread.sleep} to minimize flakiness.
 *
 * <p>Note: Awaitility is intentionally NOT a project dependency — we use a
 * simple polling helper below instead. See {@link #awaitUntil}.
 */
class DelayBufferTest {

    private DelayBuffer buffer;
    private final List<EmittedGroup> emitted = new CopyOnWriteArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        if (buffer != null) buffer.stop();
    }

    // ── Basic release timing ───────────────────────────────────────────────

    @Test
    void eventsEmittedAfterDelayWindowElapses() throws Exception {
        buffer = new DelayBuffer(500L, Map.of(), recordingEmitter());
        buffer.start();

        buffer.accept(correlatedClose(100, "sales", "orders", "dt=2026-04-16"));
        // Must not emit before window elapses
        Thread.sleep(100);
        assertThat(emitted).isEmpty();

        // Must emit after window + quiescence interval (~2 dispatcher ticks)
        awaitUntil(() -> !emitted.isEmpty(), 5_000);

        assertThat(emitted).hasSize(1);
        EmittedGroup g = emitted.get(0);
        assertThat(g.canonicalPath).isEqualTo("sales.orders/dt=2026-04-16");
        assertThat(g.events).hasSize(1);
    }

    @Test
    void eventsOnSamePathAreGroupedAndOrdered() throws Exception {
        buffer = new DelayBuffer(400L, Map.of(), recordingEmitter());
        buffer.start();

        // Three events on the same path, arriving in non-monotonic order —
        // delay buffer must still emit them in txId order
        buffer.accept(correlatedClose(102, "sales", "orders", "dt=2026-04-16"));
        buffer.accept(correlatedClose(100, "sales", "orders", "dt=2026-04-16"));
        buffer.accept(correlatedClose(101, "sales", "orders", "dt=2026-04-16"));

        awaitUntil(() -> !emitted.isEmpty(), 5_000);

        // All three should come out as one group, sorted by txId
        assertThat(emitted).hasSize(1);
        EmittedGroup g = emitted.get(0);
        assertThat(g.events).hasSize(3);
        assertThat(g.events)
                .extracting(CorrelatedEvent::orderingTxId)
                .containsExactly(100L, 101L, 102L);
    }

    @Test
    void eventsOnDifferentPathsProduceSeparateGroups() throws Exception {
        buffer = new DelayBuffer(400L, Map.of(), recordingEmitter());
        buffer.start();

        buffer.accept(correlatedClose(200, "sales", "orders",    "dt=2026-04-16"));
        buffer.accept(correlatedClose(201, "sales", "customers", "region=US"));

        awaitUntil(() -> emitted.size() >= 2, 5_000);

        assertThat(emitted).hasSize(2);
        assertThat(emitted).extracting(g -> g.canonicalPath)
                .containsExactlyInAnyOrder(
                        "sales.orders/dt=2026-04-16",
                        "sales.customers/region=US");
    }

    // ── Per-database overrides ─────────────────────────────────────────────

    @Test
    void perDatabaseDelayOverrideIsHonored() throws Exception {
        // Default window 2s, ingest_db override 300ms — ingest events should
        // emit much faster than default events
        buffer = new DelayBuffer(2_000L, Map.of("ingest_db", 300L), recordingEmitter());
        buffer.start();

        long startMs = System.currentTimeMillis();
        buffer.accept(correlatedClose(300, "ingest_db", "events", null));
        buffer.accept(correlatedClose(301, "warehouse", "orders", "dt=X"));

        // ingest should emit within ~1s (300ms + quiescence)
        awaitUntil(() -> emitted.stream().anyMatch(g -> g.canonicalPath.startsWith("ingest_db.")), 3_000);
        long firstEmitMs = System.currentTimeMillis() - startMs;
        assertThat(firstEmitMs).isLessThan(2_500);

        // warehouse should still be waiting (2s default window)
        assertThat(emitted.stream().noneMatch(g -> g.canonicalPath.startsWith("warehouse.")))
                .isTrue();
    }

    // ── Shutdown behaviour ─────────────────────────────────────────────────

    @Test
    void stopFlushesPendingAndStagedEvents() throws Exception {
        buffer = new DelayBuffer(60_000L, Map.of(), recordingEmitter());  // 60s — won't fire
        buffer.start();

        buffer.accept(correlatedClose(500, "sales", "orders", "dt=X"));
        buffer.accept(correlatedClose(501, "other", "t",      "x=y"));

        // Events are in DelayQueue waiting; nothing emitted yet
        assertThat(emitted).isEmpty();
        assertThat(buffer.pendingCount()).isEqualTo(2);

        buffer.stop();

        // On stop, all pending events should be flushed
        assertThat(emitted).hasSize(2);
        long totalEvents = emitted.stream().mapToLong(g -> g.events.size()).sum();
        assertThat(totalEvents).isEqualTo(2);
    }

    @Test
    void emptyGroupIsNotEmitted() throws Exception {
        buffer = new DelayBuffer(200L, Map.of(), recordingEmitter());
        buffer.start();
        // No events accepted — nothing to emit
        Thread.sleep(800);
        assertThat(emitted).isEmpty();
    }

    // ── Test helpers ───────────────────────────────────────────────────────

    // ── Replication lag ────────────────────────────────────────────────────

    @Test
    void lagIsZeroWhenNothingIsStaged() throws Exception {
        buffer = new DelayBuffer(500L, Map.of(), recordingEmitter());
        buffer.start();
        assertThat(buffer.oldestPendingAgeMillis()).isZero();
    }

    @Test
    void lagStaysZeroWhileTheClockAdvancesWithNoEvents() throws Exception {
        // The regression that matters. artio_dr_watermark_age_seconds grew by
        // wall clock whenever the primary was quiet, so a healthy caught-up
        // cluster reported hours of "lag" and paged. Lag must be about pending
        // work, not about elapsed time.
        buffer = new DelayBuffer(500L, Map.of(), recordingEmitter());
        buffer.start();

        Thread.sleep(1_200);

        assertThat(buffer.oldestPendingAgeMillis())
                .as("an idle primary is not lag")
                .isZero();
    }

    @Test
    void lagReflectsPendingWorkAndClearsOnceFlushed() throws Exception {
        buffer = new DelayBuffer(300L, Map.of(), recordingEmitter());
        buffer.start();

        buffer.accept(correlatedClose(100, "sales", "orders", "dt=2026-04-16"));

        // Once the event matures into staging it is pending, so lag is positive.
        awaitUntil(() -> buffer.oldestPendingAgeMillis() > 0, 5_000);

        // …and returns to zero when the group is dispatched.
        awaitUntil(() -> !emitted.isEmpty(), 5_000);
        awaitUntil(() -> buffer.oldestPendingAgeMillis() == 0, 5_000);
    }

    // ── Batching period ────────────────────────────────────────────────────

    @Test
    void aLongerBatchWindowGroupsArrivalsThatWouldOtherwiseSplit() throws Exception {
        // The delay window delays each event on its own; only the batch window
        // decides how many matured events travel together. With a wide batch
        // window, events arriving over several hundred ms land in ONE group.
        buffer = new DelayBuffer(200L, 1_500L, Map.of(), recordingEmitter());
        buffer.start();

        for (int i = 0; i < 5; i++) {
            buffer.accept(correlatedClose(100 + i, "sales", "orders", "dt=2026-04-16"));
            Thread.sleep(120);
        }

        awaitUntil(() -> !emitted.isEmpty(), 10_000);
        Thread.sleep(500);   // allow any further groups to appear

        assertThat(emitted)
                .as("one batch window should collect every arrival")
                .hasSize(1);
        assertThat(emitted.get(0).events).hasSize(5);
    }

    private PathGroupEmitter recordingEmitter() {
        return (path, events) -> emitted.add(new EmittedGroup(path, new ArrayList<>(events)));
    }

    private static CorrelatedEvent correlatedClose(long txId, String db, String table, String partSpec) {
        HdfsEvent h = new HdfsEvent(txId, HdfsEvent.Type.CLOSE,
                partSpec != null
                        ? "/warehouse/" + db + ".db/" + table + "/" + partSpec + "/f" + txId + ".parq"
                        : "/warehouse/" + db + ".db/" + table + "/f" + txId + ".parq",
                null, 1024, List.of("dn-01"), Instant.now());
        HmsEvent m = new HmsEvent(txId + 10_000, HmsEvent.Type.ADD_PARTITION,
                db, table, partSpec, "{}", Instant.now());
        return CorrelatedEvent.correlated(h, m);
    }

    private static void awaitUntil(java.util.function.BooleanSupplier condition, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() >= deadline) {
                throw new AssertionError("Condition not satisfied within " + timeoutMs + "ms");
            }
            Thread.sleep(50);
        }
    }

    private record EmittedGroup(String canonicalPath, List<CorrelatedEvent> events) {}
}
