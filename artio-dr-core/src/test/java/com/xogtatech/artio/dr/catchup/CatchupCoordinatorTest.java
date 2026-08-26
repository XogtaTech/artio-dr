/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Decision-tree tests for {@link CatchupCoordinator}. Uses pure
 * {@link CatchupStrategy} test doubles — the production strategies stay
 * {@code final}.
 */
class CatchupCoordinatorTest {

    private InMemoryStateStore  stateStore;
    private RecordingEmitter    emitter;
    private MockStrategy        seeding;
    private MockStrategy        editLog;
    private MockStrategy        distcp;
    private CatchupCoordinator  coordinator;

    @BeforeEach
    void setUp() throws Exception {
        stateStore = new InMemoryStateStore();
        stateStore.start();
        emitter    = new RecordingEmitter();
        seeding    = new MockStrategy("SeedMock",    stateStore);
        editLog    = new MockStrategy("EditLogMock", stateStore);
        distcp     = new MockStrategy("DistCpMock",  stateStore);
        coordinator = new CatchupCoordinator(
                stateStore, emitter, seeding, editLog, distcp);
    }

    @Test
    void uninitializedWatermarkRunsSeedingThenEditLog() throws Exception {
        seeding.setResult(CatchupStrategy.Result.needsEditLogReplay(1000L));
        editLog.setResult(CatchupStrategy.Result.done(1500L));

        long finalTxId = coordinator.runToLive();

        assertThat(finalTxId).isEqualTo(1500L);
        assertThat(seeding.calls).isEqualTo(1);
        assertThat(editLog.calls).isEqualTo(1);
        assertThat(distcp.calls).isEqualTo(0);
        assertThat(stateStore.phaseHistory).containsExactly(
                DaemonPhase.SEEDING,
                DaemonPhase.CATCHING_UP_EDIT_LOG,
                DaemonPhase.LIVE);
    }

    @Test
    void initializedWatermarkRunsOnlyEditLog() throws Exception {
        stateStore.writeWatermarks(new Watermarks(500L, 0L, Instant.now()));
        editLog.setResult(CatchupStrategy.Result.done(1200L));

        long finalTxId = coordinator.runToLive();

        assertThat(finalTxId).isEqualTo(1200L);
        assertThat(seeding.calls).isEqualTo(0);
        assertThat(editLog.calls).isEqualTo(1);
        assertThat(distcp.calls).isEqualTo(0);
        assertThat(stateStore.phaseHistory).containsExactly(
                DaemonPhase.CATCHING_UP_EDIT_LOG,
                DaemonPhase.LIVE);
    }

    @Test
    void editLogEscalatesToDistCpWhichChainsBackToEditLog() throws Exception {
        stateStore.writeWatermarks(new Watermarks(500L, 0L, Instant.now()));

        editLog.queueResults(
                CatchupStrategy.Result.needsDistCpRescue(500L),
                CatchupStrategy.Result.done(3000L));
        distcp.setResult(CatchupStrategy.Result.needsEditLogReplay(2500L));

        long finalTxId = coordinator.runToLive();

        assertThat(finalTxId).isEqualTo(3000L);
        assertThat(seeding.calls).isEqualTo(0);
        assertThat(editLog.calls).isEqualTo(2);
        assertThat(distcp.calls).isEqualTo(1);
        assertThat(stateStore.phaseHistory).containsExactly(
                DaemonPhase.CATCHING_UP_EDIT_LOG,
                DaemonPhase.CATCHING_UP_DISTCP,
                DaemonPhase.CATCHING_UP_EDIT_LOG,
                DaemonPhase.LIVE);
    }

    @Test
    void resumedSeedingPhaseRestartsSeeding() throws Exception {
        stateStore.writePhase(DaemonPhase.SEEDING);
        stateStore.phaseHistory.clear();
        stateStore.writeWatermarks(new Watermarks(800L, 0L, Instant.now()));

        seeding.setResult(CatchupStrategy.Result.needsEditLogReplay(1000L));
        editLog.setResult(CatchupStrategy.Result.done(1500L));

        coordinator.runToLive();

        assertThat(seeding.calls).isEqualTo(1);
        assertThat(editLog.calls).isEqualTo(1);
        assertThat(stateStore.phaseHistory).containsExactly(
                DaemonPhase.SEEDING,
                DaemonPhase.CATCHING_UP_EDIT_LOG,
                DaemonPhase.LIVE);
    }

    @Test
    void resumedDistCpPhaseRestartsDistCp() throws Exception {
        stateStore.writePhase(DaemonPhase.CATCHING_UP_DISTCP);
        stateStore.phaseHistory.clear();
        stateStore.writeWatermarks(new Watermarks(500L, 0L, Instant.now()));

        distcp.setResult(CatchupStrategy.Result.needsEditLogReplay(2500L));
        editLog.setResult(CatchupStrategy.Result.done(3000L));

        coordinator.runToLive();

        assertThat(distcp.calls).isEqualTo(1);
        assertThat(editLog.calls).isEqualTo(1);
        assertThat(stateStore.phaseHistory).containsExactly(
                DaemonPhase.CATCHING_UP_DISTCP,
                DaemonPhase.CATCHING_UP_EDIT_LOG,
                DaemonPhase.LIVE);
    }

    @Test
    void seedingMustChainIntoEditLogReplay() {
        seeding.setResult(CatchupStrategy.Result.done(999L));

        assertThatThrownBy(coordinator::runToLive)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("FSImage seeding returned unexpected next phase");
    }

    // ── Test doubles ───────────────────────────────────────────────────────

    private static final class RecordingEmitter implements CatchupEventEmitter {
        final List<Emission> emissions = new CopyOnWriteArrayList<>();
        @Override public void emit(String canonicalPath, List<CorrelatedEvent> events) {
            emissions.add(new Emission(canonicalPath, List.copyOf(events)));
        }
        record Emission(String canonicalPath, List<CorrelatedEvent> events) {}
    }

    private static final class MockStrategy implements CatchupStrategy {
        private final String     label;
        private final StateStore stateStore;
        private final List<CatchupStrategy.Result> queue = new ArrayList<>();
        private CatchupStrategy.Result fallback;
        int calls;

        MockStrategy(String label, StateStore stateStore) {
            this.label      = label;
            this.stateStore = stateStore;
        }

        @Override public String name() { return label; }

        @Override
        public Result execute(Watermarks start, CatchupEventEmitter emitter) throws Exception {
            calls++;
            Result result = queue.isEmpty() ? fallback : queue.remove(0);
            // Real strategies persist their own progress — an anchor txId when
            // escalating, the final txId when done — BEFORE returning, so the
            // coordinator's re-read of the store sees it. Model that here
            // instead of a hand-set advance-to value that silently skipped the
            // write whenever only queueResults() had been called.
            long target = Math.max(start.getLastHdfsTxId(), result.advancedToTxId);
            stateStore.writeWatermarks(new Watermarks(
                    target, start.getLastHmsEventId(), Instant.now()));
            return result;
        }

        void setResult(CatchupStrategy.Result r) {
            this.fallback = r;
        }

        void queueResults(CatchupStrategy.Result... results) {
            for (CatchupStrategy.Result r : results) queue.add(r);
        }
    }

    private static final class InMemoryStateStore implements StateStore {
        volatile Watermarks watermarks = Watermarks.uninitialized();
        volatile DaemonPhase phase = DaemonPhase.STARTING;
        final List<DaemonPhase> phaseHistory = new CopyOnWriteArrayList<>();

        @Override public void start() {}
        @Override public Watermarks readWatermarks() { return watermarks; }
        @Override public void writeWatermarks(Watermarks w) { this.watermarks = w; }
        @Override public DaemonPhase readPhase() { return phase; }
        @Override public void writePhase(DaemonPhase p) { this.phase = p; phaseHistory.add(p); }
        @Override public String readSparkAppId() { return null; }
        @Override public void writeSparkAppId(String id) {}
        @Override public void clearSparkAppId() {}
        @Override public boolean isAcidExcluded(String db, String t) { return false; }
        @Override public void markAcidExcluded(String db, String t) {}
        @Override public int countAcidExcluded() { return 0; }
        @Override public void markInflight(String b, String p, long f, long l) {}
        @Override public void clearInflight(String b) {}
        @Override public Set<String> readInflightBatchIds() { return Set.of(); }
        @Override public void close() {}
    }
}
