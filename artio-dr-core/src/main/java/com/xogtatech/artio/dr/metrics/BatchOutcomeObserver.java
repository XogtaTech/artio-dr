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

import com.xogtatech.artio.dr.common.BatchOutcome;

import java.util.List;
import java.util.Objects;

/**
 * Consumes {@link BatchOutcome}s and increments the corresponding Prometheus
 * counters/histograms. The dispatcher calls {@link #observe} once per batch,
 * alongside the audit write.
 *
 * <p>This stays separate from the {@code AuditWriter} because the two have
 * different operational semantics:
 * <ul>
 *     <li>Audit persists per-batch rows — serializable, durable, queryable
 *     <li>Metrics aggregate totals — in-memory, scrape-exposed, non-durable
 * </ul>
 *
 * <p>A single batch outcome updates multiple metrics in concert: the
 * batches_total counter (by status), copy_tasks_total (by status aggregated
 * from the outcome's task count and failure count), bytes_transferred_total
 * (per sink name in the outcome), and the batch duration histogram.
 */
public final class BatchOutcomeObserver {

    private final ArtioDrMetrics metrics;

    public BatchOutcomeObserver(ArtioDrMetrics metrics) {
        this.metrics = Objects.requireNonNull(metrics);
    }

    /**
     * Counts what only the per-file completions say: copies the encryption-zone
     * guard refused. The outcome carries a single failure sample, not each one.
     */
    public void observeCompletions(List<com.xogtatech.artio.dr.common.CopyCompletion> completions) {
        if (completions == null) return;
        for (com.xogtatech.artio.dr.common.CopyCompletion cc : completions) {
            if (cc.getStatus() == com.xogtatech.artio.dr.common.CopyCompletion.Status.FAILED
                    && com.xogtatech.artio.dr.common.PlaintextCopyRefusedException.isRefusal(cc.getErrorMessage())) {
                metrics.copyRefusedPlaintextTotal.inc();
            }
        }
    }

    public void observe(BatchOutcome outcome) {
        if (outcome == null) return;

        metrics.batchesTotal.labels(outcome.getStatus().name()).inc();
        metrics.batchDurationSeconds.observe(outcome.getDurationMs() / 1000.0);
        metrics.batchTaskCount.observe(outcome.getTaskCount());

        int failed     = outcome.getFailedTxIds().size();
        int successful = Math.max(0, outcome.getTaskCount() - failed);
        if (successful > 0) metrics.copyTasksTotal.labels("OK").inc(successful);
        if (failed     > 0) metrics.copyTasksTotal.labels("FAILED").inc(failed);

        // Bytes split evenly across sinks — the outcome only carries an aggregate,
        // but the sink list lets us attribute. Dividing by sink count gives a
        // reasonable per-sink estimate; exact per-sink bytes would require a
        // sink-labelled histogram inside CopyCompletion that we don't currently
        // persist. Good enough for dashboard aggregates.
        List<String> sinks = outcome.getSinkNames();
        if (!sinks.isEmpty() && outcome.getTotalBytes() > 0) {
            long perSink = outcome.getTotalBytes() / sinks.size();
            for (String sink : sinks) {
                metrics.bytesTransferredTotal.labels(sink).inc(perSink);
            }
        }
    }
}
