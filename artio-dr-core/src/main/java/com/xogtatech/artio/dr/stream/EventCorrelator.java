/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.stream;

import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.daemon.ActiveComponent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Correlates HDFS and HMS events into logical replication units.
 *
 * <p>HDFS Inotify and HMS Notification Log describe the same logical mutation from
 * two different angles. A CLOSE on {@code /warehouse/db/t/part=X/f.parquet} and an
 * {@code ADD_PARTITION} on {@code db.t (part=X)} describe one event; they arrive
 * independently and typically within seconds of each other.
 *
 * <p>The correlator pairs them within a configurable window (default 5 seconds)
 * using correlation keys derived from the canonical table path and partition spec.
 * Events that time out without a partner are emitted unpaired — external tables
 * generate no HMS events, and some HMS events (schema changes) generate no HDFS
 * activity.
 *
 * <p><b>Ordering guarantee:</b> the correlator preserves HDFS txId and HMS eventId
 * ordering within their streams — but does NOT provide global ordering. The delay
 * buffer in Drop 3 provides the per-path strict FIFO guarantee.
 *
 * <p><b>Thread model:</b>
 * <ul>
 *     <li>Incoming HDFS and HMS events are accepted on the caller threads (stream pollers)
 *     <li>A dedicated reaper thread scans for timed-out entries and emits them
 *     <li>All emissions go to the downstream {@link EventSink} — may be called from any thread
 * </ul>
 *
 * <p>The map is sized to avoid unbounded growth — events that time out at the window
 * duration are removed by the reaper even if no partner ever arrives.
 */
public final class EventCorrelator implements ActiveComponent {

    private static final Logger log = LoggerFactory.getLogger(EventCorrelator.class);
    private static final long REAP_INTERVAL_MS = 1000L;

    private final long correlationWindowMs;
    private final EventSink sink;

    /** Pending HDFS events awaiting an HMS partner, keyed by correlation key. */
    private final ConcurrentMap<String, List<PendingHdfs>> pendingHdfs = new ConcurrentHashMap<>();

    /** Pending HMS events awaiting an HDFS partner, keyed by correlation key. */
    private final ConcurrentMap<String, List<PendingHms>>  pendingHms  = new ConcurrentHashMap<>();

    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread reaperThread;

    public EventCorrelator(long correlationWindowMs, EventSink sink) {
        this.correlationWindowMs = correlationWindowMs;
        this.sink = Objects.requireNonNull(sink);
    }

    @Override
    public String name() { return "EventCorrelator"; }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) return;
        reaperThread = new Thread(this::reapLoop, "artio-dr-correlator-reaper");
        reaperThread.setDaemon(true);
        reaperThread.start();
        log.info("EventCorrelator started (window={}ms)", correlationWindowMs);
    }

    @Override
    public void stop() throws Exception {
        if (!running.compareAndSet(true, false)) return;
        if (reaperThread != null) {
            reaperThread.interrupt();
            reaperThread.join(TimeUnit.SECONDS.toMillis(5));
        }
        // Flush any remaining pending events downstream on shutdown so nothing is lost
        flushAllPending();
        log.info("EventCorrelator stopped");
    }

    // ── Ingestion ──────────────────────────────────────────────────────────

    /**
     * Accept an HDFS event. Called by the HDFS stream's poll thread.
     *
     * <p>If a matching HMS event is already pending, they are paired and emitted
     * immediately. Otherwise the HDFS event is held for up to {@code correlationWindowMs}
     * waiting for a partner.
     *
     * <p>Multiple HDFS events can share one correlation key (several files closed
     * in the same partition within the window) — they queue, they never replace
     * each other.
     */
    public void acceptHdfs(HdfsEvent hdfs) {
        if (!hdfs.isReplicable()) {
            // APPEND, UNKNOWN — pass through without correlation attempt
            sink.accept(CorrelatedEvent.hdfsOnly(hdfs));
            return;
        }

        String key = keyForHdfs(hdfs);
        if (key == null) {
            // Non-table-scoped path (e.g. /tmp/x) — emit as HDFS-only
            sink.accept(CorrelatedEvent.hdfsOnly(hdfs));
            return;
        }

        PendingHms partner = takePendingHms(key);
        if (partner != null) {
            sink.accept(CorrelatedEvent.correlated(hdfs, partner.event));
            return;
        }

        pendingHdfs.compute(key, (k, list) -> {
            List<PendingHdfs> l = (list == null) ? new ArrayList<>() : list;
            l.add(new PendingHdfs(hdfs, Instant.now()));
            return l;
        });
    }

    /**
     * Accept an HMS event. Called by the HMS stream's poll thread.
     */
    public void acceptHms(HmsEvent hms) {
        String key = hms.correlationKey();
        if (key == null) {
            // Database-level event — no correlation possible, pass through
            sink.accept(CorrelatedEvent.hmsOnly(hms));
            return;
        }

        PendingHdfs partner = takePendingHdfs(key);
        if (partner != null) {
            sink.accept(CorrelatedEvent.correlated(partner.event, hms));
            return;
        }

        pendingHms.compute(key, (k, list) -> {
            List<PendingHms> l = (list == null) ? new ArrayList<>() : list;
            l.add(new PendingHms(hms, Instant.now()));
            return l;
        });
    }

    /** Removes and returns the OLDEST pending HMS event for the key, or null. */
    private PendingHms takePendingHms(String key) {
        List<PendingHms> removed = pendingHms.compute(key, (k, list) -> {
            if (list == null || list.isEmpty()) return null;   // remove entry
            return list;
        });
        if (removed == null) return null;
        synchronized (removed) {
            if (removed.isEmpty()) return null;
            return removed.remove(0);
        }
    }

    /** Removes and returns the OLDEST pending HDFS event for the key, or null. */
    private PendingHdfs takePendingHdfs(String key) {
        List<PendingHdfs> removed = pendingHdfs.compute(key, (k, list) -> {
            if (list == null || list.isEmpty()) return null;   // remove entry
            return list;
        });
        if (removed == null) return null;
        synchronized (removed) {
            if (removed.isEmpty()) return null;
            return removed.remove(0);
        }
    }

    // ── Reaper ─────────────────────────────────────────────────────────────

    private void reapLoop() {
        Duration window = Duration.ofMillis(correlationWindowMs);
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(REAP_INTERVAL_MS);
                reapOnce(Instant.now(), window);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.error("Reaper loop encountered error — continuing", e);
            }
        }
    }

    private void reapOnce(Instant now, Duration window) {
        // HDFS-side timeouts — reap per-event, keep the rest of the queue
        for (Map.Entry<String, List<PendingHdfs>> e : pendingHdfs.entrySet()) {
            List<PendingHdfs> list = e.getValue();
            List<PendingHdfs> timedOut = new ArrayList<>();
            synchronized (list) {
                Iterator<PendingHdfs> it = list.iterator();
                while (it.hasNext()) {
                    PendingHdfs p = it.next();
                    if (Duration.between(p.receivedAt, now).compareTo(window) >= 0) {
                        timedOut.add(p);
                        it.remove();
                    }
                }
            }
            for (PendingHdfs p : timedOut) {
                sink.accept(CorrelatedEvent.hdfsOnly(p.event));
            }
            pendingHdfs.compute(e.getKey(), (k, l) -> (l == null || l.isEmpty()) ? null : l);
        }
        // HMS-side timeouts
        for (Map.Entry<String, List<PendingHms>> e : pendingHms.entrySet()) {
            List<PendingHms> list = e.getValue();
            List<PendingHms> timedOut = new ArrayList<>();
            synchronized (list) {
                Iterator<PendingHms> it = list.iterator();
                while (it.hasNext()) {
                    PendingHms p = it.next();
                    if (Duration.between(p.receivedAt, now).compareTo(window) >= 0) {
                        timedOut.add(p);
                        it.remove();
                    }
                }
            }
            for (PendingHms p : timedOut) {
                sink.accept(CorrelatedEvent.hmsOnly(p.event));
            }
            pendingHms.compute(e.getKey(), (k, l) -> (l == null || l.isEmpty()) ? null : l);
        }
    }

    private void flushAllPending() {
        List<CorrelatedEvent> toEmit = new ArrayList<>();
        for (List<PendingHdfs> list : pendingHdfs.values()) {
            synchronized (list) {
                for (PendingHdfs p : list) toEmit.add(CorrelatedEvent.hdfsOnly(p.event));
            }
        }
        for (List<PendingHms> list : pendingHms.values()) {
            synchronized (list) {
                for (PendingHms p : list) toEmit.add(CorrelatedEvent.hmsOnly(p.event));
            }
        }
        pendingHdfs.clear();
        pendingHms.clear();
        for (CorrelatedEvent ce : toEmit) {
            try { sink.accept(ce); }
            catch (RuntimeException ex) { log.warn("Sink rejected flush of {}", ce, ex); }
        }
    }

    // ── Correlation key derivation ─────────────────────────────────────────

    /**
     * Derives a correlation key from an HDFS event's path. This is a heuristic
     * based on canonical warehouse path layout:
     *
     * <pre>
     *   /warehouse/db.db/table                     → "db.table"
     *   /warehouse/db.db/table/part=X              → "db.table/part=X"
     *   /warehouse/db.db/table/part=X/part=Y       → "db.table/part=X/part=Y"
     *   /warehouse/db.db/table/part=X/file.parq    → "db.table/part=X"  (file stripped)
     * </pre>
     *
     * Returns null for paths outside warehouse layout.
     */
    static String keyForHdfs(HdfsEvent event) {
        String path = event.getPath();
        if (path == null) return null;

        int dbIdx = path.indexOf(".db/");
        if (dbIdx < 0) return null;

        // Extract db name (directory preceding ".db/")
        int dbStart = path.lastIndexOf('/', dbIdx - 1) + 1;
        String db = path.substring(dbStart, dbIdx);

        // Remainder after ".db/" is table-and-below
        String afterDb = path.substring(dbIdx + 4);
        if (afterDb.isEmpty()) return null;

        String[] parts = afterDb.split("/");
        if (parts.length == 0) return null;

        StringBuilder key = new StringBuilder(db).append('.').append(parts[0]);
        for (int i = 1; i < parts.length; i++) {
            String p = parts[i];
            // Partition segment: "col=val". File segment does not contain '=' before first '/'.
            if (p.contains("=")) {
                key.append('/').append(p);
            } else {
                // File name encountered — stop, we've reached the leaf
                break;
            }
        }
        return key.toString();
    }

    // ── Pending records ────────────────────────────────────────────────────

    private record PendingHdfs(HdfsEvent event, Instant receivedAt) {}
    private record PendingHms (HmsEvent  event, Instant receivedAt) {}
}
