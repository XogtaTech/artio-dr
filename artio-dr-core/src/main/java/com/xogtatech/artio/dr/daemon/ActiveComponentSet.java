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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Composite that starts and stops registered {@link ActiveComponent}s in order.
 *
 * <p>Startup order is registration order. Shutdown order is reverse. This preserves
 * the dependency direction: components registered later may depend on components
 * registered earlier (e.g. Spark job manager depends on task writer depends on
 * delay buffer depends on event streams).
 *
 * <p>If any component fails to start, already-started components are stopped in
 * reverse order before the exception is rethrown. This preserves the invariant
 * that a failed startup leaves no running components behind.
 */
public final class ActiveComponentSet {

    private static final Logger log = LoggerFactory.getLogger(ActiveComponentSet.class);

    private final List<ActiveComponent> components = new ArrayList<>();
    private boolean started = false;

    /**
     * Index one past the last component that was successfully started, or -1
     * when nothing has started. Tracked separately from {@link #started}
     * because phased startup ({@link #startUpTo} + {@link #startRemainder})
     * leaves components running while {@code started} is still false — e.g.
     * when the catch-up chain between the phases fails. {@link #stopAll()}
     * must stop those partially-started components, not no-op.
     */
    private int startedUpTo = -1;

    public synchronized void register(ActiveComponent component) {
        if (started) {
            throw new IllegalStateException(
                "Cannot register '" + component.name() + "' after startAll()");
        }
        components.add(component);
    }

    public synchronized void startAll() throws Exception {
        if (started) return;
        List<ActiveComponent> startedSoFar = new ArrayList<>();
        try {
            for (ActiveComponent c : components) {
                log.info("Starting active component: {}", c.name());
                c.start();
                startedSoFar.add(c);
                startedUpTo = components.indexOf(c) + 1;
            }
            started = true;
        } catch (Exception e) {
            log.error("Failure starting active component — rolling back", e);
            rollback(startedSoFar);
            startedUpTo = -1;
            throw e;
        }
    }

    /**
     * Phased startup: starts components up to and including the one whose
     * {@code name()} matches {@code upToName}. Returns the index of that
     * component so a subsequent {@link #startRemainder(int)} call can
     * continue from just past it.
     *
     * <p>This exists to let the daemon run catch-up between a preparatory
     * batch of components (the dispatcher pipeline) and the final batch
     * (the live event sources). Components before catch-up must be running
     * so the catch-up coordinator can emit events into them; components
     * after catch-up must stay stopped until the daemon is ready for live
     * traffic.
     *
     * <p>If any component fails to start, already-started components are
     * rolled back as with {@link #startAll()}.
     */
    public synchronized int startUpTo(String upToName) throws Exception {
        if (started) return -1;
        int targetIndex = -1;
        for (int i = 0; i < components.size(); i++) {
            if (components.get(i).name().equals(upToName)) { targetIndex = i; break; }
        }
        if (targetIndex < 0) {
            throw new IllegalArgumentException(
                    "startUpTo: no registered component named '" + upToName + "'");
        }
        List<ActiveComponent> startedSoFar = new ArrayList<>();
        try {
            for (int i = 0; i <= targetIndex; i++) {
                ActiveComponent c = components.get(i);
                log.info("Starting active component (phase 1): {}", c.name());
                c.start();
                startedSoFar.add(c);
                startedUpTo = i + 1;
            }
            return targetIndex;
        } catch (Exception e) {
            log.error("Failure in phased startup — rolling back", e);
            rollback(startedSoFar);
            startedUpTo = -1;
            throw e;
        }
    }

    /**
     * Start the components after index {@code fromExclusive} (result of a prior
     * {@link #startUpTo}) through the end. Marks the set as fully started
     * on success.
     */
    public synchronized void startRemainder(int fromExclusive) throws Exception {
        if (started) return;
        List<ActiveComponent> startedSoFar = new ArrayList<>();
        try {
            for (int i = fromExclusive + 1; i < components.size(); i++) {
                ActiveComponent c = components.get(i);
                log.info("Starting active component (phase 2): {}", c.name());
                c.start();
                startedSoFar.add(c);
            }
            started = true;
        } catch (Exception e) {
            log.error("Failure in phase-2 startup — rolling back everything", e);
            // For phase-2 failure we tear down EVERYTHING, not just phase-2 components
            List<ActiveComponent> all = new ArrayList<>(components.subList(0, fromExclusive + 1));
            all.addAll(startedSoFar);
            rollback(all);
            startedUpTo = -1;
            throw e;
        }
    }

    public synchronized void stopAll() {
        // Stop anything that was actually started — including a partial
        // phased startup (phase 1 done, phase 2 never ran because catch-up
        // failed). The old `if (!started) return;` guard leaked phase-1
        // components (dispatcher, delay buffer, correlator) running on a
        // node that had lost leadership.
        if (startedUpTo < 0) return;
        List<ActiveComponent> reverse = new ArrayList<>(components.subList(0, startedUpTo));
        Collections.reverse(reverse);
        for (ActiveComponent c : reverse) {
            try {
                log.info("Stopping active component: {}", c.name());
                c.stop();
            } catch (Exception e) {
                log.warn("Error stopping component '{}' — continuing shutdown", c.name(), e);
            }
        }
        started = false;
        startedUpTo = -1;
    }

    private void rollback(List<ActiveComponent> startedSoFar) {
        Collections.reverse(startedSoFar);
        for (ActiveComponent c : startedSoFar) {
            try { c.stop(); }
            catch (Exception ex) { log.warn("Error during rollback stop of '{}'", c.name(), ex); }
        }
    }
}
