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
import com.xogtatech.artio.dr.daemon.ActiveComponent;
import com.xogtatech.artio.dr.stream.EventSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.ToLongFunction;

/**
 * Central delay buffer: the ordering and grouping mechanism of Artio DR.
 *
 * <p><b>Purpose</b>: buffer every incoming {@link CorrelatedEvent} for the
 * configured delay window (default 5 minutes, overridable per database), then
 * dispatch all events that share the same canonical path together in strict
 * txId order. This gives the downstream Spark copy engine coherent per-path
 * groups rather than one-event-at-a-time dribble.
 *
 * <p><b>Non-goals</b>:
 * <ul>
 *     <li>Filtering or dropping events — every event is always emitted
 *     <li>Deduplication — idempotent downstream handles duplicates
 *     <li>Net-zero cancellation (e.g. CREATE+DELETE within window) — DR is an
 *         exact mirror; accidental deletes are HDFS snapshots' problem
 * </ul>
 *
 * <p><b>Thread model</b>:
 * <ul>
 *     <li>Incoming events accepted on the caller's thread via {@link #accept}
 *     <li>A dedicated dispatcher thread takes from the {@link DelayQueue} as
 *         envelopes mature, routes to per-path staging lists, and emits groups
 *         whose trailing event is at least one full window old
 *     <li>The emitter callback runs on the dispatcher thread — implementations
 *         (task writer, test recorders) must not block indefinitely
 * </ul>
 *
 * <p><b>Correctness invariant</b>: for any two events A and B on the same
 * canonical path with txId(A) &lt; txId(B), A is emitted strictly before B.
 * Events on different canonical paths may be emitted in any order.
 *
 * <p><b>Backpressure</b>: the delay buffer is bounded only by available heap.
 * If the emitter is slower than the incoming rate for an extended period, the
 * DelayQueue grows unboundedly. This is acceptable because the realistic
 * bottleneck is Spark task file consumption, and backpressure from there takes
 * the form of catch-up mode (Drop 5), not delay buffer overflow.
 */
public final class DelayBuffer implements ActiveComponent, EventSink {

    private static final Logger log = LoggerFactory.getLogger(DelayBuffer.class);

    /**
     * Interval at which the dispatcher wakes to check for path groups that are
     * ready to flush (i.e. their trailing event has crossed the release instant).
     * Independent of the delay window itself — this is the dispatcher's tick rate.
     */
    private static final long DISPATCHER_TICK_MS = 500L;

    private final long defaultDelayMs;
    /**
     * How long matured events accumulate in staging before the group is
     * dispatched — the actual batching period.
     *
     * <p>This is a separate control from {@link #defaultDelayMs}, and confusing
     * the two is easy: the delay window is applied to each event
     * <em>individually</em> in the {@link DelayQueue}, so raising it delays
     * everything without making batches any larger. Events only meet each other
     * here, after maturing, and only those arriving within this interval share a
     * batch. Left at the dispatcher tick, a run of 3000 files dispatched as 154
     * batches of ~19; the batching period is what changes that.
     */
    private final long batchWindowMs;
    private final Map<String, Long> delayByDatabase;
    private final PathGroupEmitter emitter;
    private final ToLongFunction<Instant> clockMs;  // injectable for tests

    /** Primary delay structure: all envelopes by release time. */
    private final DelayQueue<DelayedEnvelope> queue = new DelayQueue<>();

    /** Per-path accumulator: events matured from the queue, awaiting group flush. */
    private final ConcurrentMap<String, List<CorrelatedEvent>> staging = new ConcurrentHashMap<>();

    /** Per-path "earliest-release instant" watermark — used to decide when to flush. */
    private final ConcurrentMap<String, Instant> oldestStaged = new ConcurrentHashMap<>();

    /**
     * Per-path arrival instant of the oldest event still staged. Tracked
     * separately from {@link #oldestStaged}, which holds a release instant:
     * release is arrival plus a per-database delay, so backing arrival out of it
     * would mean re-resolving that override per event. This map is the basis of
     * {@link #oldestPendingAgeMillis()}.
     */
    private final ConcurrentMap<String, Instant> oldestArrival = new ConcurrentHashMap<>();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread dispatcher;

    public DelayBuffer(long defaultDelayMs,
                       Map<String, Long> delayByDatabase,
                       PathGroupEmitter emitter) {
        this(defaultDelayMs, 2 * DISPATCHER_TICK_MS, delayByDatabase, emitter, i -> i.toEpochMilli());
    }

    public DelayBuffer(long defaultDelayMs,
                       long batchWindowMs,
                       Map<String, Long> delayByDatabase,
                       PathGroupEmitter emitter) {
        this(defaultDelayMs, batchWindowMs, delayByDatabase, emitter, i -> i.toEpochMilli());
    }

    /** Test-visible constructor with injectable clock. */
    DelayBuffer(long defaultDelayMs,
                Map<String, Long> delayByDatabase,
                PathGroupEmitter emitter,
                ToLongFunction<Instant> clockMs) {
        this(defaultDelayMs, 2 * DISPATCHER_TICK_MS, delayByDatabase, emitter, clockMs);
    }

    /** Test-visible constructor with injectable clock and batching period. */
    DelayBuffer(long defaultDelayMs,
                long batchWindowMs,
                Map<String, Long> delayByDatabase,
                PathGroupEmitter emitter,
                ToLongFunction<Instant> clockMs) {
        this.defaultDelayMs  = defaultDelayMs;
        // Never below one tick, or the dispatcher would flush before it has had
        // a chance to observe the arrivals it is meant to group.
        this.batchWindowMs   = Math.max(DISPATCHER_TICK_MS, batchWindowMs);
        this.delayByDatabase = delayByDatabase == null
                                ? Map.of() : Map.copyOf(delayByDatabase);
        this.emitter         = Objects.requireNonNull(emitter);
        this.clockMs         = Objects.requireNonNull(clockMs);
    }

    @Override public String name() { return "DelayBuffer"; }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) return;
        dispatcher = new Thread(this::dispatchLoop, "artio-dr-delay-dispatcher");
        dispatcher.setDaemon(true);
        dispatcher.start();
        log.info("DelayBuffer started (defaultDelayMs={}, batchWindowMs={}, overrides={})",
                 defaultDelayMs, batchWindowMs, delayByDatabase);
    }

    @Override
    public void stop() throws Exception {
        if (!running.compareAndSet(true, false)) return;
        if (dispatcher != null) {
            dispatcher.interrupt();
            dispatcher.join(TimeUnit.SECONDS.toMillis(10));
        }
        // Flush all remaining events so nothing is lost on shutdown
        flushAllStaging();
        flushAllPending();
        log.info("DelayBuffer stopped");
    }

    // ── EventSink intake ───────────────────────────────────────────────────

    @Override
    public void accept(CorrelatedEvent event) {
        long delayMs = resolveDelayMs(event);
        Instant releaseAt = Instant.ofEpochMilli(
                clockMs.applyAsLong(Instant.now()) + delayMs);
        queue.offer(new DelayedEnvelope(event, releaseAt));
    }

    /** Returns the delay window applicable to this event, honoring per-database overrides. */
    private long resolveDelayMs(CorrelatedEvent event) {
        String db = extractDatabase(event);
        if (db != null) {
            Long override = delayByDatabase.get(db);
            if (override != null) return override;
        }
        return defaultDelayMs;
    }

    private static String extractDatabase(CorrelatedEvent event) {
        if (event.getHmsEvent() != null && event.getHmsEvent().getDatabase() != null) {
            return event.getHmsEvent().getDatabase();
        }
        // For HDFS_ONLY events, extract from canonical path (db.table/...)
        String cp = CanonicalPathResolver.resolve(event);
        if (cp != null && !cp.equals(CanonicalPathResolver.UNSCOPED)) {
            int dot = cp.indexOf('.');
            if (dot > 0) return cp.substring(0, dot);
        }
        return null;
    }

    // ── Dispatcher ─────────────────────────────────────────────────────────

    private void dispatchLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                // 1. Drain any events whose release time has arrived into staging
                DelayedEnvelope env;
                while ((env = queue.poll(DISPATCHER_TICK_MS, TimeUnit.MILLISECONDS)) != null) {
                    stage(env);
                }

                // 2. Examine staging — flush any path group that has settled
                flushSettledGroups();

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.error("Dispatcher tick encountered error — continuing", e);
            }
        }
    }

    private void stage(DelayedEnvelope env) {
        String canonicalPath = CanonicalPathResolver.resolve(env.event);
        staging.compute(canonicalPath, (k, existing) -> {
            List<CorrelatedEvent> list = (existing == null) ? new ArrayList<>() : existing;
            list.add(env.event);
            return list;
        });
        oldestStaged.putIfAbsent(canonicalPath, env.releaseAt);
        oldestArrival.putIfAbsent(canonicalPath, Instant.ofEpochMilli(clockMs.applyAsLong(Instant.now())));
    }

    /**
     * Flushes any staged path group whose oldest event has been accumulating for
     * at least {@link #batchWindowMs}.
     *
     * <p>Everything in staging has already served its delay window, so this is a
     * pure batching interval: it decides how many matured events travel
     * together, and therefore how many Spark jobs a given volume costs. Only
     * events arriving within this interval of each other share a batch —
     * raising the delay window alone does not group them, because the delay is
     * applied per event before they ever meet here.
     */
    private void flushSettledGroups() {
        long nowMs = clockMs.applyAsLong(Instant.now());
        long batchThresholdMs = nowMs - batchWindowMs;

        List<String> toFlush = new ArrayList<>();
        for (Map.Entry<String, Instant> e : oldestStaged.entrySet()) {
            if (e.getValue().toEpochMilli() <= batchThresholdMs) {
                toFlush.add(e.getKey());
            }
        }
        for (String path : toFlush) {
            flushPath(path);
        }
    }

    private void flushPath(String canonicalPath) {
        List<CorrelatedEvent> events = staging.remove(canonicalPath);
        oldestStaged.remove(canonicalPath);
        Instant arrival = oldestArrival.remove(canonicalPath);
        if (events == null || events.isEmpty()) return;

        events.sort(Comparator.comparingLong(CorrelatedEvent::orderingTxId));
        try {
            emitter.emit(canonicalPath, events);
        } catch (Exception e) {
            log.error("Emitter failed for path {} ({} events) — re-staging for retry",
                      canonicalPath, events.size(), e);
            // Re-stage at the head of the line so order is preserved across retry
            staging.compute(canonicalPath, (k, existing) -> {
                if (existing == null) return new ArrayList<>(events);
                List<CorrelatedEvent> merged = new ArrayList<>(events);
                merged.addAll(existing);
                return merged;
            });
            oldestStaged.putIfAbsent(canonicalPath, Instant.ofEpochMilli(clockMs.applyAsLong(Instant.now())));
            // Keep the ORIGINAL arrival across a retry: these events have been
            // waiting since then, and resetting it would under-report lag for
            // exactly the group that is stuck.
            oldestArrival.putIfAbsent(canonicalPath,
                    arrival != null ? arrival : Instant.ofEpochMilli(clockMs.applyAsLong(Instant.now())));
        }
    }

    // ── Shutdown flush ─────────────────────────────────────────────────────

    private void flushAllStaging() {
        Map<String, List<CorrelatedEvent>> snapshot = new HashMap<>(staging);
        staging.clear();
        oldestStaged.clear();
        oldestArrival.clear();
        for (Map.Entry<String, List<CorrelatedEvent>> entry : snapshot.entrySet()) {
            entry.getValue().sort(Comparator.comparingLong(CorrelatedEvent::orderingTxId));
            try {
                emitter.emit(entry.getKey(), entry.getValue());
            } catch (Exception e) {
                log.error("Shutdown flush failed for path {} — events lost", entry.getKey(), e);
            }
        }
    }

    private void flushAllPending() {
        // NOTE: DelayQueue.poll() only returns elements whose delay has
        // EXPIRED — events still inside the delay window would be silently
        // dropped. Drain via the iterator, which visits every element
        // regardless of remaining delay, then clear.
        Map<String, List<CorrelatedEvent>> byPath = new HashMap<>();
        for (DelayedEnvelope env : queue) {
            String cp = CanonicalPathResolver.resolve(env.event);
            byPath.computeIfAbsent(cp, k -> new ArrayList<>()).add(env.event);
        }
        queue.clear();
        for (Map.Entry<String, List<CorrelatedEvent>> entry : byPath.entrySet()) {
            entry.getValue().sort(Comparator.comparingLong(CorrelatedEvent::orderingTxId));
            try {
                emitter.emit(entry.getKey(), entry.getValue());
            } catch (Exception e) {
                log.error("Shutdown pending-flush failed for path {}", entry.getKey(), e);
            }
        }
    }

    // ── Test accessors ─────────────────────────────────────────────────────

    /** Returns the number of events currently in the DelayQueue (not yet matured). */
    int pendingCount() { return queue.size(); }

    /**
     * Age of the oldest event still waiting to be replicated, in milliseconds,
     * or 0 when nothing is staged.
     *
     * <p>This is the daemon's real replication lag — how much data would be lost
     * if the primary were lost right now. It is deliberately not
     * {@code watermark age}: that measures time since the watermark last
     * <em>moved</em>, which a quiet primary makes grow without bound, so a
     * healthy fully-caught-up cluster reports hours of "lag" simply because
     * nobody wrote anything. This returns 0 in that case.
     *
     * <p>Scope: events staged in this buffer. A batch already dispatched but not
     * yet collected is excluded — that interval is one batch duration and is
     * separately visible as {@code artio_dr_batch_duration_seconds}.
     */
    public long oldestPendingAgeMillis() {
        long now = clockMs.applyAsLong(Instant.now());
        long oldest = Long.MAX_VALUE;
        for (Instant t : oldestArrival.values()) {
            oldest = Math.min(oldest, t.toEpochMilli());
        }
        return oldest == Long.MAX_VALUE ? 0L : Math.max(0L, now - oldest);
    }

    /** Returns the number of path groups currently staged awaiting quiescence. */
    int stagedGroupCount() { return staging.size(); }
}
