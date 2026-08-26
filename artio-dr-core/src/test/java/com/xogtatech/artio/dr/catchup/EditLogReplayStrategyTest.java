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
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.source.EditLogOp;
import com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord;
import com.xogtatech.artio.dr.state.StateStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class EditLogReplayStrategyTest {

    private InMemoryStateStore stateStore;
    private RecordingEmitter   emitter;
    private MockEditLogByteSource source;

    @BeforeEach
    void setUp() throws Exception {
        stateStore = new InMemoryStateStore();
        stateStore.start();
        emitter    = new RecordingEmitter();
        source     = new MockEditLogByteSource();
    }

    @Test
    void translatesCloseDeleteRenameMkdir() {
        EditRecord close  = new EditRecord(100L, EditLogOp.OP_CLOSE.code, "/a.parq", null, 1024L, 0L);
        EditRecord delete = new EditRecord(101L, EditLogOp.OP_DELETE.code, "/a.parq", null, -1L, 0L);
        EditRecord rename = new EditRecord(102L, EditLogOp.OP_RENAME.code, "/a.parq", "/b.parq", -1L, 0L);
        EditRecord mkdir  = new EditRecord(103L, EditLogOp.OP_MKDIR.code, "/warehouse/newdir", null, -1L, 0L);

        assertThat(EditLogReplayStrategy.translate(close).getType()).isEqualTo(HdfsEvent.Type.CLOSE);
        assertThat(EditLogReplayStrategy.translate(delete).getType()).isEqualTo(HdfsEvent.Type.UNLINK);
        assertThat(EditLogReplayStrategy.translate(rename).getType()).isEqualTo(HdfsEvent.Type.RENAME);
        assertThat(EditLogReplayStrategy.translate(mkdir).getType()).isEqualTo(HdfsEvent.Type.CREATE);
    }

    @Test
    void skipsNonReplicationOps() {
        EditRecord open     = new EditRecord(100L, EditLogOp.OP_ADD.code,             "/a.parq", null, -1L, 0L);
        EditRecord perm     = new EditRecord(101L, EditLogOp.OP_SET_PERMISSIONS.code, "/a.parq", null, -1L, 0L);
        EditRecord owner    = new EditRecord(102L, EditLogOp.OP_SET_OWNER.code,       "/a.parq", null, -1L, 0L);
        EditRecord repl     = new EditRecord(103L, EditLogOp.OP_SET_REPLICATION.code, "/a.parq", null, -1L, 0L);
        EditRecord append   = new EditRecord(104L, EditLogOp.OP_APPEND.code,          "/a.parq", null, -1L, 0L);
        EditRecord times    = new EditRecord(105L, EditLogOp.OP_TIMES.code,           "/a.parq", null, -1L, 0L);

        assertThat(EditLogReplayStrategy.translate(open)).isNull();
        assertThat(EditLogReplayStrategy.translate(perm)).isNull();
        assertThat(EditLogReplayStrategy.translate(owner)).isNull();
        assertThat(EditLogReplayStrategy.translate(repl)).isNull();
        assertThat(EditLogReplayStrategy.translate(append)).isNull();
        assertThat(EditLogReplayStrategy.translate(times)).isNull();
    }

    @Test
    void replaysOneSegmentAndAdvancesWatermark() throws Exception {
        // Watermark at tx 99; one segment [100, 105] with 3 CLOSE ops
        stateStore.writeWatermarks(new Watermarks(99L, 0L, Instant.now()));
        source.addSegment(100L, 105L, List.of(
                new EditRecord(100L, EditLogOp.OP_CLOSE.code, "/warehouse/sales.db/orders/dt=2026-04-16/a.parq", null, 1024L, 0L),
                new EditRecord(102L, EditLogOp.OP_CLOSE.code, "/warehouse/sales.db/orders/dt=2026-04-16/b.parq", null, 2048L, 0L),
                new EditRecord(105L, EditLogOp.OP_CLOSE.code, "/warehouse/sales.db/orders/dt=2026-04-16/c.parq", null, 4096L, 0L)));

        EditLogReplayStrategy strategy = new EditLogReplayStrategy(source, stateStore, "mock");
        CatchupStrategy.Result result = strategy.execute(
                stateStore.readWatermarks(), emitter);

        assertThat(result.next).isEqualTo(CatchupStrategy.Result.NextPhase.DONE);
        assertThat(result.advancedToTxId).isEqualTo(105L);
        assertThat(stateStore.readWatermarks().getLastHdfsTxId()).isEqualTo(105L);
        assertThat(emitter.emissions).hasSize(1);   // one path group, three events
        assertThat(emitter.emissions.get(0).events).hasSize(3);
    }

    @Test
    void emptyManifestEscalatesToDistCp() throws Exception {
        stateStore.writeWatermarks(new Watermarks(500L, 0L, Instant.now()));
        // source has no segments — simulates retention exhaustion

        EditLogReplayStrategy strategy = new EditLogReplayStrategy(source, stateStore, "mock");
        CatchupStrategy.Result result = strategy.execute(
                stateStore.readWatermarks(), emitter);

        assertThat(result.next).isEqualTo(CatchupStrategy.Result.NextPhase.DISTCP_RESCUE);
        assertThat(emitter.emissions).isEmpty();
    }

    @Test
    void gapAtSegmentStartEscalatesToDistCp() throws Exception {
        // Watermark at 100, but earliest segment starts at 500 — gap from 101-499 lost
        stateStore.writeWatermarks(new Watermarks(100L, 0L, Instant.now()));
        source.addSegment(500L, 505L, List.of(
                new EditRecord(500L, EditLogOp.OP_CLOSE.code, "/a.parq", null, 1024L, 0L)));

        EditLogReplayStrategy strategy = new EditLogReplayStrategy(source, stateStore, "mock");
        CatchupStrategy.Result result = strategy.execute(
                stateStore.readWatermarks(), emitter);

        assertThat(result.next).isEqualTo(CatchupStrategy.Result.NextPhase.DISTCP_RESCUE);
        // Watermark must not have advanced
        assertThat(stateStore.readWatermarks().getLastHdfsTxId()).isEqualTo(100L);
    }

    @Test
    void persistsWatermarkAtEachSegmentBoundary() throws Exception {
        stateStore.writeWatermarks(new Watermarks(99L, 0L, Instant.now()));
        source.addSegment(100L, 105L, List.of(
                new EditRecord(100L, EditLogOp.OP_CLOSE.code, "/a.parq", null, 1024L, 0L)));
        source.addSegment(106L, 110L, List.of(
                new EditRecord(106L, EditLogOp.OP_CLOSE.code, "/b.parq", null, 2048L, 0L)));
        source.addSegment(111L, 120L, List.of(
                new EditRecord(111L, EditLogOp.OP_CLOSE.code, "/c.parq", null, 4096L, 0L)));

        EditLogReplayStrategy strategy = new EditLogReplayStrategy(source, stateStore, "mock");
        strategy.execute(stateStore.readWatermarks(), emitter);

        assertThat(stateStore.readWatermarks().getLastHdfsTxId()).isEqualTo(120L);
        // All three segments were processed
        assertThat(source.segmentsParsed).hasSize(3);
    }

    // ── Test doubles ───────────────────────────────────────────────────────

    private static final class RecordingEmitter implements CatchupEventEmitter {
        final List<Emission> emissions = new CopyOnWriteArrayList<>();

        @Override
        public void emit(String canonicalPath, List<CorrelatedEvent> events) {
            emissions.add(new Emission(canonicalPath, List.copyOf(events)));
        }

        record Emission(String canonicalPath, List<CorrelatedEvent> events) {}
    }

    private static final class MockEditLogByteSource implements EditLogByteSource {
        private final List<Segment>  segments      = new ArrayList<>();
        private final List<List<EditRecord>> parsed = new ArrayList<>();
        final List<Long>             segmentsParsed = new ArrayList<>();

        void addSegment(long first, long last, List<EditRecord> records) {
            segments.add(new Segment(first, last, "mock://" + first + "-" + last));
            parsed.add(records);
        }

        @Override
        public List<Segment> manifest(long fromTxId) {
            List<Segment> out = new ArrayList<>();
            for (Segment s : segments) {
                if (s.lastTxId > fromTxId) out.add(s);
            }
            return out;
        }

        @Override
        public List<EditRecord> fetchAndParse(Segment segment) {
            for (int i = 0; i < segments.size(); i++) {
                if (segments.get(i).firstTxId == segment.firstTxId) {
                    segmentsParsed.add(segment.firstTxId);
                    return parsed.get(i);
                }
            }
            throw new IllegalArgumentException("Unknown segment: " + segment);
        }
    }

    /** Minimal in-memory StateStore for this test. */
    private static final class InMemoryStateStore implements StateStore {
        private volatile Watermarks watermarks = Watermarks.uninitialized();
        private volatile DaemonPhase phase = DaemonPhase.STARTING;

        @Override public void start() {}
        @Override public Watermarks readWatermarks() { return watermarks; }
        @Override public void writeWatermarks(Watermarks w) { this.watermarks = w; }
        @Override public DaemonPhase readPhase() { return phase; }
        @Override public void writePhase(DaemonPhase p) { this.phase = p; }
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
