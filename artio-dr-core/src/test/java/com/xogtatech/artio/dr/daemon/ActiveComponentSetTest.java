/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.daemon;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ActiveComponentSetTest {

    @Test
    void startsAndStopsInOrder() throws Exception {
        List<String> events = new ArrayList<>();
        ActiveComponentSet set = new ActiveComponentSet();
        set.register(recordingComponent("A", events));
        set.register(recordingComponent("B", events));
        set.register(recordingComponent("C", events));

        set.startAll();
        assertThat(events).containsExactly("start-A", "start-B", "start-C");

        events.clear();
        set.stopAll();
        assertThat(events).containsExactly("stop-C", "stop-B", "stop-A");
    }

    @Test
    void failedStartRollsBackAlreadyStarted() {
        List<String> events = new ArrayList<>();
        ActiveComponentSet set = new ActiveComponentSet();
        set.register(recordingComponent("A", events));
        set.register(new ActiveComponent() {
            @Override public String name() { return "B"; }
            @Override public void start() { throw new RuntimeException("boom"); }
            @Override public void stop()  { events.add("stop-B"); }
        });
        set.register(recordingComponent("C", events));

        assertThatThrownBy(set::startAll).hasMessageContaining("boom");
        // A was started, so must be stopped; B never started, C never reached
        assertThat(events).containsExactly("start-A", "stop-A");
    }

    @Test
    void stopAllIsIdempotent() throws Exception {
        ActiveComponentSet set = new ActiveComponentSet();
        AtomicBoolean stopped = new AtomicBoolean();
        set.register(new ActiveComponent() {
            @Override public String name() { return "X"; }
            @Override public void start() {}
            @Override public void stop()  { stopped.set(true); }
        });
        set.startAll();
        set.stopAll();
        assertThat(stopped).isTrue();

        // second stopAll is a no-op
        stopped.set(false);
        set.stopAll();
        assertThat(stopped).isFalse();
    }

    @Test
    void registrationAfterStartIsRejected() throws Exception {
        ActiveComponentSet set = new ActiveComponentSet();
        set.register(recordingComponent("A", new ArrayList<>()));
        set.startAll();

        assertThatThrownBy(() -> set.register(recordingComponent("Late", new ArrayList<>())))
                .isInstanceOf(IllegalStateException.class);
    }

    // ── Regression: partial phased startup must not leak components ────────

    /**
     * Regression: startUpTo() succeeded (phase 1 components running) but
     * startRemainder() was never called — e.g. the catch-up chain between
     * the phases failed and the daemon lost leadership. The old stopAll()
     * guard (`if (!started) return;`) leaked the phase-1 components running
     * on a passive node. stopAll() must stop them.
     */
    @Test
    void stopAllStopsPhase1ComponentsWhenPhase2NeverRan() throws Exception {
        List<String> events = new ArrayList<>();
        ActiveComponentSet set = new ActiveComponentSet();
        set.register(recordingComponent("Dispatcher", events));
        set.register(recordingComponent("DelayBuffer", events));
        set.register(recordingComponent("EventCorrelator", events));
        set.register(recordingComponent("InotifySource", events));

        int idx = set.startUpTo("EventCorrelator");
        assertThat(events).containsExactly(
                "start-Dispatcher", "start-DelayBuffer", "start-EventCorrelator");

        // Phase 2 never runs (catch-up failed, leadership lost)
        events.clear();
        set.stopAll();

        // Phase-1 components must be stopped in reverse order
        assertThat(events).containsExactly(
                "stop-EventCorrelator", "stop-DelayBuffer", "stop-Dispatcher");
    }
    /** Phase-2 failure rolls back everything, and a later stopAll() is a no-op. */
    @Test
    void phase2FailureRollsBackAndLaterStopAllIsNoOp() throws Exception {
        List<String> events = new ArrayList<>();
        ActiveComponentSet set = new ActiveComponentSet();
        set.register(recordingComponent("A", events));
        set.register(recordingComponent("B", events));
        set.register(new ActiveComponent() {
            @Override public String name() { return "C"; }
            @Override public void start() { throw new RuntimeException("phase2-boom"); }
            @Override public void stop()  { events.add("stop-C"); }
        });

        int idx = set.startUpTo("B");
        assertThatThrownBy(() -> set.startRemainder(idx))
                .hasMessageContaining("phase2-boom");

        // Everything rolled back
        assertThat(events).containsExactly("start-A", "start-B", "stop-B", "stop-A");

        // stopAll after full rollback must not re-stop anything
        events.clear();
        set.stopAll();
        assertThat(events).isEmpty();
    }

    private static ActiveComponent recordingComponent(String n, List<String> events) {
        return new ActiveComponent() {
            @Override public String name() { return n; }
            @Override public void start()  { events.add("start-" + n); }
            @Override public void stop()   { events.add("stop-"  + n); }
        };
    }
}
