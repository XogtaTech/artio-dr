/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Exercises HmsMetadataSink with an in-memory {@link HmsMetadataSink.HmsReplayer}
 * double. Validates path rewriting, idempotency swallowing, and filtering of
 * informational events.
 */
class HmsMetadataSinkTest {

    private InMemoryReplayer  replayer;
    private HmsMetadataSink   sink;

    @BeforeEach
    void setUp() {
        replayer = new InMemoryReplayer();
        sink = new HmsMetadataSink(
                "test-hms",
                "thrift://dr-hms:9083",
                "hdfs://primary-nn:8020",
                "hdfs://dr-nn:8020",
                replayer);
    }

    @Test
    void rewritesPathsFromPrimaryToDrPrefix() throws Exception {
        HmsEvent event = event(42L, HmsEvent.Type.CREATE_TABLE,
                "{\"location\":\"hdfs://primary-nn:8020/warehouse/sales.db/orders\"}");

        sink.replay(event, List.of());

        assertThat(replayer.calls).hasSize(1);
        assertThat(replayer.calls.get(0).body)
                .contains("hdfs://dr-nn:8020/warehouse/sales.db/orders")
                .doesNotContain("primary-nn:8020");
    }

    @Test
    void rewriteHandlesMultipleOccurrences() {
        String body = "{\"location\":\"hdfs://primary-nn:8020/a\"," +
                      "\"partitions\":[\"hdfs://primary-nn:8020/b\",\"hdfs://primary-nn:8020/c\"]}";
        String rewritten = sink.rewritePaths(body);
        assertThat(rewritten).doesNotContain("primary-nn");
        assertThat(countOccurrences(rewritten, "hdfs://dr-nn:8020")).isEqualTo(3);
    }

    @Test
    void swallowsAlreadyExistsAsIdempotent() throws Exception {
        replayer.throwOnNextApply(new HmsMetadataSink.AlreadyExistsLike("already exists"));

        HmsEvent event = event(43L, HmsEvent.Type.CREATE_TABLE, "{}");
        sink.replay(event, List.of());

        assertThat(sink.getEventsReplayedTotal()).isEqualTo(0L);
        assertThat(sink.getEventsSwallowedIdempotentTotal()).isEqualTo(1L);
    }

    @Test
    void swallowsNoSuchObjectAsIdempotent() throws Exception {
        replayer.throwOnNextApply(new HmsMetadataSink.NoSuchObjectLike("missing"));

        HmsEvent event = event(44L, HmsEvent.Type.DROP_TABLE, "{}");
        sink.replay(event, List.of());

        assertThat(sink.getEventsSwallowedIdempotentTotal()).isEqualTo(1L);
    }

    @Test
    void propagatesOtherExceptions() {
        replayer.throwOnNextApply(new RuntimeException("thrift connect refused"));

        HmsEvent event = event(45L, HmsEvent.Type.ALTER_TABLE, "{}");
        assertThatThrownBy(() -> sink.replay(event, List.of()))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("thrift connect refused");
    }

    @Test
    void skipsInformationalEvents() throws Exception {
        sink.replay(event(46L, HmsEvent.Type.INSERT, "{}"), List.of());
        sink.replay(event(47L, HmsEvent.Type.OTHER,  "{}"), List.of());

        assertThat(replayer.calls).isEmpty();
        assertThat(sink.getEventsReplayedTotal()).isZero();
    }

    @Test
    void countsSuccessfulReplays() throws Exception {
        sink.replay(event(48L, HmsEvent.Type.CREATE_DATABASE, "{}"), List.of());
        sink.replay(event(49L, HmsEvent.Type.CREATE_TABLE,     "{}"), List.of());
        sink.replay(event(50L, HmsEvent.Type.ADD_PARTITION,    "{}"), List.of());

        assertThat(sink.getEventsReplayedTotal()).isEqualTo(3L);
        assertThat(sink.getEventsSwallowedIdempotentTotal()).isZero();
    }

    // ── Test helpers ──────────────────────────────────────────────────────

    private static HmsEvent event(long id, HmsEvent.Type type, String body) {
        return new HmsEvent(id, type, "sales", "orders", "dt=2026-04-16",
                body, Instant.now());
    }

    private static int countOccurrences(String s, String substr) {
        int count = 0, idx = 0;
        while ((idx = s.indexOf(substr, idx)) >= 0) { count++; idx += substr.length(); }
        return count;
    }

    private static final class InMemoryReplayer implements HmsMetadataSink.HmsReplayer {
        final List<Call> calls = new ArrayList<>();
        private RuntimeException pendingThrow;

        void throwOnNextApply(RuntimeException rt) { this.pendingThrow = rt; }

        @Override
        public void apply(HmsEvent event, String rewrittenBody) {
            if (pendingThrow != null) {
                RuntimeException t = pendingThrow;
                pendingThrow = null;
                throw t;
            }
            calls.add(new Call(event, rewrittenBody));
        }

        @Override public void close() {}
        record Call(HmsEvent event, String body) {}
    }
}
