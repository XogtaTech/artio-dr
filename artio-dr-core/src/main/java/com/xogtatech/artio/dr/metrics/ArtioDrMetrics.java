/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.metrics;

import com.xogtatech.artio.dr.audit.AuditWriter;
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import io.prometheus.client.hotspot.DefaultExports;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Central Prometheus metric registry for the Artio DR daemon.
 *
 * <p>Two kinds of metrics:
 * <ul>
 *     <li><b>Push-style (Counter/Histogram)</b>: incremented by components
 *         when events happen. These track totals and distributions — batches
 *         dispatched, bytes transferred, batch durations.
 *     <li><b>Pull-style (Gauge with callback)</b>: evaluated on every scrape.
 *         These reflect point-in-time state — queue depths, watermark lag,
 *         daemon phase, HA role. The registry polls component accessors
 *         rather than tracking state itself.
 * </ul>
 *
 * <p><b>Naming convention:</b> {@code artio_dr_<subsystem>_<metric>_<unit>}
 * following Prometheus conventions. Counters end in {@code _total}; gauges
 * omit {@code _total}; durations use {@code _seconds} with histograms.
 *
 * <p><b>Labels:</b> kept to a minimum. Per-sink metrics use a {@code sink}
 * label; per-status metrics use {@code status}; per-op-type metrics use
 * {@code op}. We avoid high-cardinality labels (no table names, no paths).
 */
public final class ArtioDrMetrics {

    private static final Logger log = LoggerFactory.getLogger(ArtioDrMetrics.class);

    private static final double[] DURATION_BUCKETS_SECONDS = {
            0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600
    };

    private static final double[] BYTES_BUCKETS = {
            1024,              // 1 KB
            1024 * 1024,       // 1 MB
            10L * 1024 * 1024,
            100L * 1024 * 1024,
            1024L * 1024 * 1024,       // 1 GB
            10L * 1024 * 1024 * 1024
    };

    private final CollectorRegistry registry;

    // ── Dispatch metrics ──────────────────────────────────────────────────
    public final Counter   batchesTotal;         // labels: status
    public final Counter   copyTasksTotal;       // labels: status
    public final Counter   bytesTransferredTotal; // labels: sink
    public final Histogram batchDurationSeconds;
    public final Histogram batchTaskCount;
    public final Gauge     inflightBatches;

    // ── Audit metrics ─────────────────────────────────────────────────────
    public final Gauge     auditQueueDepth;
    public final Counter   auditRowsWrittenTotal;
    public final Counter   auditRowsDroppedTotal;
    public final Counter   auditFlushFailuresTotal;
    public final Gauge     auditLastFlushAgeSeconds;
    public final Gauge     auditDbHealthy;

    // ── Catch-up metrics ──────────────────────────────────────────────────
    public final Gauge     catchupPhase;
    public final Counter   catchupEventsEmittedTotal;   // labels: strategy
    public final Counter   catchupSegmentsProcessedTotal;
    public final Counter   catchupStrategyInvocations;  // labels: strategy, outcome
    public final Histogram catchupStrategyDurationSeconds;

    // ── Metadata sink metrics ─────────────────────────────────────────────
    public final Counter   metadataEventsReplayedTotal; // labels: sink, kind
    public final Counter   metadataEventsSwallowedTotal;
    public final Counter   metadataReplayFailuresTotal; // labels: sink

    // ── Watermark / lag metrics ───────────────────────────────────────────
    public final Gauge     watermarkHdfsTxId;
    public final Gauge     watermarkHmsEventId;
    public final Gauge     watermarkAgeSeconds;
    public final Gauge     replicationLagSeconds;
    public final Gauge     delayWindowSeconds;
    public final Gauge     delayBatchWindowSeconds;

    // ── Daemon state metrics ──────────────────────────────────────────────
    public final Gauge     daemonPhase;      // enum ordinal
    public final Gauge     daemonLeader;     // 1 = active, 0 = passive
    public final Gauge     daemonUpSeconds;
    public final Counter   daemonFailoverEventsTotal;
    public final Counter   eventsFilteredTotal;       // preparation-stage PathFilter drops

    // ── Exclusions and refusals ───────────────────────────────────────────
    public final Gauge     acidTablesExcluded;
    public final Counter   acidSkippedTotal;           // labels: stream
    public final Counter   copyRefusedPlaintextTotal;

    // ── Spark dispatch metrics ────────────────────────────────────────────
    public final Gauge     sparkContextWindowAgeSeconds;
    public final Counter   sparkContextRotationsTotal;

    private final ScheduledExecutorService gaugePoller;
    private volatile boolean started = false;

    public ArtioDrMetrics() {
        this(new CollectorRegistry());
    }

    public ArtioDrMetrics(CollectorRegistry registry) {
        this.registry = Objects.requireNonNull(registry);

        // Dispatch
        this.batchesTotal = Counter.build()
                .name("artio_dr_batches_total")
                .help("Total batches dispatched, labeled by outcome status.")
                .labelNames("status")
                .register(registry);
        this.copyTasksTotal = Counter.build()
                .name("artio_dr_copy_tasks_total")
                .help("Individual copy tasks executed, by outcome.")
                .labelNames("status")
                .register(registry);
        this.bytesTransferredTotal = Counter.build()
                .name("artio_dr_bytes_transferred_total")
                .help("Bytes copied to each sink (OK completions only).")
                .labelNames("sink")
                .register(registry);
        this.batchDurationSeconds = Histogram.build()
                .name("artio_dr_batch_duration_seconds")
                .help("End-to-end batch duration from emit to completion.")
                .buckets(DURATION_BUCKETS_SECONDS)
                .register(registry);
        this.batchTaskCount = Histogram.build()
                .name("artio_dr_batch_task_count")
                .help("Tasks per batch.")
                .buckets(1, 5, 10, 25, 50, 100, 250, 500, 1000)
                .register(registry);
        this.inflightBatches = Gauge.build()
                .name("artio_dr_inflight_batches")
                .help("Batches currently in flight (collected from ZK).")
                .register(registry);

        // Audit
        this.auditQueueDepth = Gauge.build()
                .name("artio_dr_audit_queue_depth")
                .help("Depth of the async audit writer's in-memory queue.")
                .register(registry);
        this.auditRowsWrittenTotal = Counter.build()
                .name("artio_dr_audit_rows_written_total")
                .help("Audit rows successfully committed.")
                .register(registry);
        this.auditRowsDroppedTotal = Counter.build()
                .name("artio_dr_audit_rows_dropped_total")
                .help("Audit rows dropped due to queue saturation (DROP_OLDEST policy).")
                .register(registry);
        this.auditFlushFailuresTotal = Counter.build()
                .name("artio_dr_audit_flush_failures_total")
                .help("Audit batch INSERT failures (DB transient errors, schema drift, etc.).")
                .register(registry);
        this.auditLastFlushAgeSeconds = Gauge.build()
                .name("artio_dr_audit_last_flush_age_seconds")
                .help("Seconds since the last successful audit flush; -1 if never flushed.")
                .register(registry);
        this.auditDbHealthy = Gauge.build()
                .name("artio_dr_audit_db_healthy")
                .help("1 = audit DB is reachable and healthy, 0 = not.")
                .register(registry);

        // Catch-up
        this.catchupPhase = Gauge.build()
                .name("artio_dr_catchup_phase")
                .help("Daemon phase as ordinal (see DaemonPhase enum).")
                .register(registry);
        this.catchupEventsEmittedTotal = Counter.build()
                .name("artio_dr_catchup_events_emitted_total")
                .help("Events emitted during catch-up, labeled by strategy.")
                .labelNames("strategy")
                .register(registry);
        this.catchupSegmentsProcessedTotal = Counter.build()
                .name("artio_dr_catchup_segments_processed_total")
                .help("Edit-log segments fully processed during catch-up.")
                .register(registry);
        this.catchupStrategyInvocations = Counter.build()
                .name("artio_dr_catchup_strategy_invocations_total")
                .help("Catch-up strategy invocations, labeled by strategy + outcome.")
                .labelNames("strategy", "outcome")
                .register(registry);
        this.catchupStrategyDurationSeconds = Histogram.build()
                .name("artio_dr_catchup_strategy_duration_seconds")
                .help("Catch-up strategy runtime per invocation.")
                .labelNames("strategy")
                .buckets(1, 10, 30, 60, 300, 900, 1800, 3600, 7200)
                .register(registry);

        // Metadata
        this.metadataEventsReplayedTotal = Counter.build()
                .name("artio_dr_metadata_events_replayed_total")
                .help("HMS events successfully replayed to a metadata sink.")
                .labelNames("sink", "kind")
                .register(registry);
        this.metadataEventsSwallowedTotal = Counter.build()
                .name("artio_dr_metadata_events_swallowed_total")
                .help("Metadata events swallowed as idempotent (AlreadyExists / NoSuchObject).")
                .labelNames("sink")
                .register(registry);
        this.metadataReplayFailuresTotal = Counter.build()
                .name("artio_dr_metadata_replay_failures_total")
                .help("Metadata replay exceptions that were neither idempotent nor recovered.")
                .labelNames("sink")
                .register(registry);

        // Watermarks
        this.watermarkHdfsTxId = Gauge.build()
                .name("artio_dr_watermark_hdfs_tx_id")
                .help("Last committed HDFS transaction ID. -1 if uninitialized.")
                .register(registry);
        this.watermarkHmsEventId = Gauge.build()
                .name("artio_dr_watermark_hms_event_id")
                .help("Last committed HMS notification ID. -1 if uninitialized.")
                .register(registry);
        this.watermarkAgeSeconds = Gauge.build()
                .name("artio_dr_watermark_age_seconds")
                .help("Seconds since the watermark last advanced. STREAM LIVENESS, NOT LAG: " +
                      "a quiet primary cannot advance the watermark, so this grows without " +
                      "bound on a healthy caught-up cluster. Alert on " +
                      "artio_dr_replication_lag_seconds instead.")
                .register(registry);
        this.delayWindowSeconds = Gauge.build()
                .name("artio_dr_delay_window_seconds")
                .help("Configured delay.windowMs: how long each event is held before it " +
                      "may dispatch. This is the floor under replication lag on this " +
                      "tier — lag below it means the measurement is wrong, not that " +
                      "replication is fast. The Go daemon has no delay buffer and does " +
                      "not publish this series at all.")
                .register(registry);
        this.delayBatchWindowSeconds = Gauge.build()
                .name("artio_dr_delay_batch_window_seconds")
                .help("Configured delay.batchWindowMs: how long matured events accumulate " +
                      "before dispatching together. Worst-case lag is windowMs plus this.")
                .register(registry);
        this.replicationLagSeconds = Gauge.build()
                .name("artio_dr_replication_lag_seconds")
                .help("Age of the oldest event still waiting to be replicated, 0 when caught " +
                      "up. The real RPO exposure: how much data would be lost if the primary " +
                      "were lost right now. Unlike watermark age this does not grow while the " +
                      "primary is merely idle.")
                .register(registry);

        // Daemon
        this.daemonPhase = Gauge.build()
                .name("artio_dr_daemon_phase")
                .help("Daemon phase as ordinal: 0=STARTING 1=SEEDING 2=CATCHING_UP_EDIT_LOG " +
                      "3=CATCHING_UP_DISTCP 4=LIVE 5=STOPPING.")
                .register(registry);
        this.daemonLeader = Gauge.build()
                .name("artio_dr_daemon_leader")
                .help("1 when this daemon is ACTIVE leader, 0 when PASSIVE.")
                .register(registry);
        this.daemonUpSeconds = Gauge.build()
                .name("artio_dr_daemon_up_seconds")
                .help("Seconds since this daemon process started.")
                .register(registry);
        this.daemonFailoverEventsTotal = Counter.build()
                .name("artio_dr_daemon_failover_events_total")
                .help("HA leadership transitions observed by this daemon.")
                .register(registry);
        this.eventsFilteredTotal = Counter.build()
                .name("artio_dr_events_filtered_total")
                .help("Events dropped at the preparation stage by the configured PathFilter.")
                .register(registry);

        // Exclusions and refusals
        this.acidTablesExcluded = Gauge.build()
                .name("artio_dr_acid_tables_excluded")
                .help("Hive ACID (transactional) tables excluded from replication, as recorded " +
                      "in the state store. Neither their metadata nor their files replicate.")
                .register(registry);
        this.acidSkippedTotal = Counter.build()
                .name("artio_dr_acid_skipped_total")
                .help("HMS events (stream=metadata) and file events (stream=files) withheld " +
                      "because they belong to a Hive ACID table.")
                .labelNames("stream")
                .register(registry);
        this.copyRefusedPlaintextTotal = Counter.build()
                .name("artio_dr_copy_refused_plaintext_total")
                .help("Files refused because they are in an HDFS encryption zone on the primary " +
                      "and their DR path is in none, so the copy would be plaintext. Each refusal " +
                      "fails that file's copy task; set allowPlaintextCopy on the sink to accept " +
                      "plaintext.")
                .register(registry);
        // Present at zero from the start, so an alert has a series to read.
        this.acidSkippedTotal.labels("metadata");
        this.acidSkippedTotal.labels("files");

        // Spark
        this.sparkContextWindowAgeSeconds = Gauge.build()
                .name("artio_dr_spark_context_window_age_seconds")
                .help("Seconds the current SparkContext has been running; rotates per window.")
                .register(registry);
        this.sparkContextRotationsTotal = Counter.build()
                .name("artio_dr_spark_context_rotations_total")
                .help("Number of SparkContext window rotations.")
                .register(registry);

        this.gaugePoller = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "artio-dr-metrics-poller");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Register callbacks that poll component state at scrape time. The daemon
     * calls this once after all components are constructed.
     */
    public synchronized void startPolling(PollSources sources) {
        if (started) return;
        started = true;
        DefaultExports.register(registry);   // JVM metrics

        final long startedAtMs = System.currentTimeMillis();

        gaugePoller.scheduleAtFixedRate(() -> {
            try {
                pollOnce(sources, startedAtMs);
            } catch (Throwable t) {
                log.warn("Metric poll failed — will retry", t);
            }
        }, 0, 5, TimeUnit.SECONDS);
        log.info("ArtioDrMetrics polling every 5s");
    }

    private void pollOnce(PollSources sources, long startedAtMs) {
        daemonUpSeconds.set((System.currentTimeMillis() - startedAtMs) / 1000.0);

        if (sources.auditWriter != null) {
            AuditWriter a = sources.auditWriter;
            auditQueueDepth.set(a.getQueueDepth());
            auditDbHealthy.set(a.isDbHealthy() ? 1 : 0);
            long lastFlush = a.getLastSuccessfulFlushEpochMs();
            auditLastFlushAgeSeconds.set(lastFlush == 0
                    ? -1 : (System.currentTimeMillis() - lastFlush) / 1000.0);
        }

        if (sources.stateStore != null) {
            try {
                Watermarks wm = sources.stateStore.readWatermarks();
                watermarkHdfsTxId  .set(wm.getLastHdfsTxId());
                watermarkHmsEventId.set(wm.getLastHmsEventId());
                if (wm.getUpdatedAt() != null) {
                    watermarkAgeSeconds.set(
                            (System.currentTimeMillis() - wm.getUpdatedAt().toEpochMilli()) / 1000.0);
                }
                DaemonPhase phase = sources.stateStore.readPhase();
                if (phase != null) daemonPhase.set(phase.ordinal());
                int inflight = sources.stateStore.readInflightBatchIds().size();
                inflightBatches.set(inflight);
                acidTablesExcluded.set(sources.stateStore.countAcidExcluded());
            } catch (Exception e) {
                log.debug("State-store poll failed (daemon may not be leader)", e);
            }
        }

        if (sources.isLeader != null) {
            daemonLeader.set(sources.isLeader.getAsBoolean() ? 1 : 0);
        }

        if (sources.pendingLagMillis != null) {
            replicationLagSeconds.set(sources.pendingLagMillis.getAsLong() / 1000.0);
        }

        if (sources.droppedEventsAdder != null) {
            long current = sources.droppedEventsAdder.sum();
            long delta = current - lastDroppedCount;
            if (delta > 0) {
                eventsFilteredTotal.inc(delta);
                lastDroppedCount = current;
            }
        }
    }

    /** Last-seen cumulative dropped count, for delta computation into the Counter. */
    private long lastDroppedCount = 0L;

    /** Stop polling. Called from daemon shutdown. */
    public synchronized void stopPolling() {
        if (!started) return;
        gaugePoller.shutdown();
        try { gaugePoller.awaitTermination(3, TimeUnit.SECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        started = false;
    }

    public CollectorRegistry registry() { return registry; }

    /** Bundle of pluggable state accessors the poller consults. */
    public static final class PollSources {
        public AuditWriter               auditWriter;
        public StateStore                stateStore;
        public java.util.function.BooleanSupplier isLeader;
        /** Monotonic running count of filtered events; deltas mirrored to eventsFilteredTotal. */
        public java.util.concurrent.atomic.LongAdder droppedEventsAdder;
        /** Oldest pending event age in ms, typically DelayBuffer::oldestPendingAgeMillis. */
        public java.util.function.LongSupplier pendingLagMillis;
    }
}
