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
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CompositeMetadataSinkTest {

    @Test
    void fansOutEventToAllDelegates() throws Exception {
        CountingSink a = new CountingSink("a");
        CountingSink b = new CountingSink("b");
        CountingSink c = new CountingSink("c");
        CompositeMetadataSink composite = new CompositeMetadataSink("all", a, b, c);

        composite.replay(event(1L), List.of());

        assertThat(a.replays).isEqualTo(1);
        assertThat(b.replays).isEqualTo(1);
        assertThat(c.replays).isEqualTo(1);
    }

    @Test
    void continuesAllDelegatesEvenIfOneFails() throws Exception {
        CountingSink a = new CountingSink("a");
        FailingSink  b = new FailingSink("b");
        CountingSink c = new CountingSink("c");
        CompositeMetadataSink composite = new CompositeMetadataSink("all", a, b, c);

        assertThatThrownBy(() -> composite.replay(event(1L), List.of()))
                .isInstanceOf(Exception.class)
                .hasMessageContaining("composite 'all' failed");

        // a and c still got their call; b failed
        assertThat(a.replays).isEqualTo(1);
        assertThat(b.attempts).isEqualTo(1);
        assertThat(c.replays).isEqualTo(1);
    }

    @Test
    void aggregatesMultipleFailures() {
        FailingSink a = new FailingSink("a");
        FailingSink b = new FailingSink("b");
        CompositeMetadataSink composite = new CompositeMetadataSink("all", a, b);

        try {
            composite.replay(event(1L), List.of());
            throw new AssertionError("should have thrown");
        } catch (Exception e) {
            assertThat(e.getSuppressed()).hasSize(2);
        }
    }

    @Test
    void emptyDelegatesListFailsConstruction() {
        assertThatThrownBy(() -> new CompositeMetadataSink("empty", new ArrayList<>()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void closeClosesAllDelegates() throws Exception {
        CountingSink a = new CountingSink("a");
        CountingSink b = new CountingSink("b");
        CompositeMetadataSink composite = new CompositeMetadataSink("all", a, b);
        composite.close();

        assertThat(a.closed).isTrue();
        assertThat(b.closed).isTrue();
    }

    // ── Test sinks ─────────────────────────────────────────────────────────

    private static HmsEvent event(long id) {
        return new HmsEvent(id, HmsEvent.Type.CREATE_TABLE, "db", "t", null, "{}", Instant.now());
    }

    private static final class CountingSink implements MetadataSink {
        final String name; int replays; boolean closed;
        CountingSink(String name) { this.name = name; }
        @Override public Kind kind() { return Kind.MANIFEST; }
        @Override public String name() { return name; }
        @Override public void replay(HmsEvent e, List<CopyCompletion> c) { replays++; }
        @Override public void close() { closed = true; }
    }

    private static final class FailingSink implements MetadataSink {
        final String name; int attempts;
        FailingSink(String name) { this.name = name; }
        @Override public Kind kind() { return Kind.HMS; }
        @Override public String name() { return name; }
        @Override public void replay(HmsEvent e, List<CopyCompletion> c) {
            attempts++;
            throw new RuntimeException(name + " always fails");
        }
        @Override public void close() {}
    }
}
