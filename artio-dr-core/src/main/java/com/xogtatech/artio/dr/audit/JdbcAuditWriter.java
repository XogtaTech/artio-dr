/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xogtatech.artio.dr.common.BatchOutcome;
import com.xogtatech.artio.dr.common.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Production {@link AuditWriter} backed by an RDBMS via JDBC.
 *
 * <p><b>Hot path (write):</b> enqueue to bounded in-memory buffer, return
 * immediately. Never blocks the dispatcher. Queue overflow triggers
 * {@code DROP_OLDEST} and increments a dropped-counter metric.
 *
 * <p><b>Cold path (flusher thread):</b> wakes every {@code flushIntervalMs}
 * (or when queue hits {@code flushMaxRows}), drains the queue, applies spill
 * logic to batches with many failures, executes batched INSERT.
 *
 * <p><b>Spill logic:</b> when a batch has more than {@code inlineThreshold}
 * failed txIds, detail is written to HDFS via {@link FailureSpillWriter} and
 * the DB row only stores the spill path. The batch row stays compact
 * regardless of failure count.
 *
 * <p><b>DB outage handling:</b> flusher logs + bumps failure counter,
 * leaves rows in the queue to retry on next cycle. If queue fills,
 * {@code DROP_OLDEST} kicks in — audit is degraded, but DR continues.
 */
public final class JdbcAuditWriter implements AuditWriter {

    private static final Logger log = LoggerFactory.getLogger(JdbcAuditWriter.class);

    private final ConnectionHolder   connections;
    private final DatabaseDialect    dialect;
    private final String             schemaName;
    private final FailureSpillWriter spillWriter;   // may be null if spill disabled
    private final int                inlineThreshold;
    private final int                flushMaxRows;
    private final long               flushIntervalMs;
    private final BlockingQueue<BatchOutcome> queue;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean dbHealthy = new AtomicBoolean(true);

    private final AtomicLong rowsWrittenTotal   = new AtomicLong();
    private final AtomicLong rowsDroppedTotal   = new AtomicLong();
    private final AtomicLong flushFailuresTotal = new AtomicLong();
    private final AtomicLong lastSuccessfulFlushMs = new AtomicLong();

    private final ObjectMapper json = JsonMapper.instance();
    private Thread flusher;

    public JdbcAuditWriter(
            ConnectionHolder   connections,
            DatabaseDialect    dialect,
            String             schemaName,
            FailureSpillWriter spillWriter,
            int                inlineThreshold,
            int                queueCapacity,
            int                flushMaxRows,
            long               flushIntervalMs) {
        this.connections     = Objects.requireNonNull(connections);
        this.dialect         = Objects.requireNonNull(dialect);
        this.schemaName      = Objects.requireNonNull(schemaName);
        this.spillWriter     = spillWriter;
        this.inlineThreshold = inlineThreshold;
        this.flushMaxRows    = flushMaxRows;
        this.flushIntervalMs = flushIntervalMs;
        this.queue           = new ArrayBlockingQueue<>(queueCapacity);
    }

    @Override
    public String name() { return "JdbcAuditWriter"; }

    @Override
    public void start() {
        if (!running.compareAndSet(false, true)) return;
        flusher = new Thread(this::flushLoop, "artio-dr-audit-flusher");
        flusher.setDaemon(true);
        flusher.start();
        log.info("JdbcAuditWriter started (dialect={}, schema={}, queueCap={}, flushMaxRows={}, flushInterval={}ms)",
                 dialect, schemaName, queue.remainingCapacity(), flushMaxRows, flushIntervalMs);
    }

    @Override
    public void stop() throws Exception {
        if (!running.compareAndSet(true, false)) return;
        if (flusher != null) {
            flusher.interrupt();
            flusher.join(TimeUnit.SECONDS.toMillis(15));
        }
        // Best-effort final flush
        try { drainAndFlush(); } catch (Exception e) { log.warn("Final flush failed", e); }
        log.info("JdbcAuditWriter stopped (rowsWritten={}, rowsDropped={}, flushFailures={})",
                 rowsWrittenTotal.get(), rowsDroppedTotal.get(), flushFailuresTotal.get());
    }

    // ── Hot path ───────────────────────────────────────────────────────────

    @Override
    public void write(BatchOutcome outcome) {
        if (!running.get() || outcome == null) return;

        // Try fast path — offer without blocking
        if (queue.offer(outcome)) return;

        // Queue full — DROP_OLDEST policy: remove head, try again
        BatchOutcome dropped = queue.poll();
        if (dropped != null) {
            rowsDroppedTotal.incrementAndGet();
            if (rowsDroppedTotal.get() % 1000 == 1) {
                log.warn("Audit queue saturated — dropping oldest entries (total dropped={})",
                         rowsDroppedTotal.get());
            }
        }
        if (!queue.offer(outcome)) {
            // Extreme contention — drop this one too
            rowsDroppedTotal.incrementAndGet();
        }
    }

    // ── Cold path: flusher ─────────────────────────────────────────────────

    private void flushLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(flushIntervalMs);
                if (queue.isEmpty()) continue;
                drainAndFlush();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // drainAndFlush handles its own DB failures internally; this
                // catches anything else (spill writer, unexpected runtime)
                log.error("Flush loop error — continuing", e);
            }
        }
    }

    /** Drain up to {@code flushMaxRows} from the queue and flush in one batch. */
    private void drainAndFlush() throws Exception {
        List<BatchOutcome> batch = new ArrayList<>(Math.min(flushMaxRows, queue.size()));
        queue.drainTo(batch, flushMaxRows);
        if (batch.isEmpty()) return;

        // Apply spill logic before writing to DB
        for (int i = 0; i < batch.size(); i++) {
            BatchOutcome o = batch.get(i);
            if (o.getFailedTxIds().size() > inlineThreshold && spillWriter != null) {
                String spillPath = spillWriter.writeSpill(o);
                if (spillPath != null) {
                    // Replace with version that has spill path set and no inline failedTxIds
                    batch.set(i, withSpill(o, spillPath));
                }
            }
        }

        Connection conn = null;
        try {
            conn = connections.borrow();
            conn.setAutoCommit(false);
            insertBatch(conn, batch);
            conn.commit();
            dbHealthy.set(true);
            lastSuccessfulFlushMs.set(System.currentTimeMillis());
            rowsWrittenTotal.addAndGet(batch.size());
        } catch (Exception e) {
            flushFailuresTotal.incrementAndGet();
            dbHealthy.set(false);
            log.warn("Audit batch flush failed ({} rows) — will retry", batch.size(), e);
            if (conn != null) {
                try { conn.rollback(); } catch (Exception ignore) {}
            }
            // Re-enqueue rows (at front would be ideal but ArrayBlockingQueue is FIFO;
            // accept out-of-order re-queue — audit ordering is not load-bearing)
            for (BatchOutcome o : batch) {
                if (!queue.offer(o)) {
                    rowsDroppedTotal.incrementAndGet();
                }
            }
        } finally {
            if (conn != null) connections.returnConnection(conn);
        }
    }

    private BatchOutcome withSpill(BatchOutcome o, String spillPath) {
        return new BatchOutcome(
                o.getBatchId(),
                o.getCanonicalPath(),
                o.getFirstTxId(),
                o.getLastTxId(),
                o.getTaskCount(),
                o.getDispatchedAt(),
                o.getCompletedAt(),
                o.getStatus(),
                o.getSinkNames(),
                o.getTotalBytes(),
                List.of(),                 // clear inline list; detail is in spill file
                o.getFailureSample(),
                spillPath);
    }

    // ── SQL INSERT ─────────────────────────────────────────────────────────

    private static final String[] INSERT_COLUMNS = {
            "batch_id", "canonical_path", "first_tx_id", "last_tx_id", "task_count",
            "dispatched_at", "completed_at", "duration_ms", "status", "sinks",
            "total_bytes", "failed_tx_ids", "failure_sample", "failure_spill_path"
    };

    private void insertBatch(Connection conn, List<BatchOutcome> batch) throws Exception {
        // Column names go through the dialect's quoting so they resolve against
        // the DDL exactly as the qualified table name does.
        String columns = String.join(", ",
                java.util.Arrays.stream(INSERT_COLUMNS).map(dialect::column).toArray(String[]::new));
        String sql = "INSERT INTO " + dialect.qualify(schemaName, "batches") +
                " (" + columns + ") VALUES (" +
                "?,".repeat(INSERT_COLUMNS.length - 1) + "?)";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (BatchOutcome o : batch) {
                int i = 1;
                ps.setString(i++, o.getBatchId());
                ps.setString(i++, o.getCanonicalPath());
                ps.setLong  (i++, o.getFirstTxId());
                ps.setLong  (i++, o.getLastTxId());
                ps.setInt   (i++, o.getTaskCount());
                ps.setTimestamp(i++, Timestamp.from(o.getDispatchedAt()));
                ps.setTimestamp(i++, Timestamp.from(o.getCompletedAt()));
                ps.setLong  (i++, o.getDurationMs());
                ps.setString(i++, o.getStatus().name());
                ps.setString(i++, String.join(",", o.getSinkNames()));
                ps.setLong  (i++, o.getTotalBytes());

                String failedTxIdsJson = o.getFailedTxIds().isEmpty()
                        ? null
                        : toJsonArray(o.getFailedTxIds());
                if (failedTxIdsJson == null) ps.setNull(i++, java.sql.Types.OTHER);
                else                          ps.setString(i++, failedTxIdsJson);

                ps.setString(i++, o.getFailureSample());
                ps.setString(i++, o.getSpillPath());
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private String toJsonArray(List<Long> ids) {
        try {
            return json.writeValueAsString(ids);
        } catch (Exception e) {
            // Fallback — manually build CSV-in-brackets; always safe for Long
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < ids.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(ids.get(i));
            }
            return sb.append(']').toString();
        }
    }

    // ── Metrics accessors ──────────────────────────────────────────────────

    @Override public long getQueueDepth()                 { return queue.size(); }
    @Override public long getRowsWrittenTotal()           { return rowsWrittenTotal.get(); }
    @Override public long getRowsDroppedTotal()           { return rowsDroppedTotal.get(); }
    @Override public long getFlushFailuresTotal()         { return flushFailuresTotal.get(); }
    @Override public long getLastSuccessfulFlushEpochMs() { return lastSuccessfulFlushMs.get(); }
    @Override public boolean isDbHealthy()                { return dbHealthy.get(); }
}
