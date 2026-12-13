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
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.exporter.common.TextFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.StringWriter;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ArtioDrMetricsTest {

    private ArtioDrMetrics metrics;
    private CollectorRegistry registry;

    @BeforeEach
    void setUp() {
        registry = new CollectorRegistry();
        metrics  = new ArtioDrMetrics(registry);
    }

    @Test
    void exposesExpectedMetricNamesInScrape() throws Exception {
        // Trigger at least one observation so counters materialize with labels
        BatchOutcomeObserver obs = new BatchOutcomeObserver(metrics);
        obs.observe(okOutcome("b-1", 10, 1024L * 1024));

        String scrape = scrape(registry);

        // Key metrics should all appear in the scrape
        assertThat(scrape).contains("artio_dr_batches_total");
        assertThat(scrape).contains("artio_dr_copy_tasks_total");
        assertThat(scrape).contains("artio_dr_bytes_transferred_total");
        assertThat(scrape).contains("artio_dr_batch_duration_seconds");
        assertThat(scrape).contains("artio_dr_audit_queue_depth");
        assertThat(scrape).contains("artio_dr_watermark_hdfs_tx_id");
        assertThat(scrape).contains("artio_dr_daemon_phase");
    }

    @Test
    void observerIncrementsBatchCounterByStatus() {
        BatchOutcomeObserver obs = new BatchOutcomeObserver(metrics);
        obs.observe(okOutcome("b-1", 10, 1024));
        obs.observe(okOutcome("b-2", 10, 1024));
        obs.observe(failedOutcome("b-3", 5));

        assertThat(getCounterValue(registry,
                "artio_dr_batches_total", "status", "OK")).isEqualTo(2.0);
        assertThat(getCounterValue(registry,
                "artio_dr_batches_total", "status", "FAILED")).isEqualTo(1.0);
    }

    @Test
    void observerDistributesBytesAcrossAllSinks() {
        BatchOutcomeObserver obs = new BatchOutcomeObserver(metrics);

        BatchOutcome outcome = new BatchOutcome(
                "b-fanout",
                "sales.orders/dt=2026-04-16",
                100L, 105L, 6,
                Instant.now().minusSeconds(1), Instant.now(),
                BatchOutcome.Status.OK,
                List.of("hdfs-dr", "s3-cold"),
                2_000_000L,       // 2 MB total
                List.of(), null, null);

        obs.observe(outcome);

        // 1 MB per sink (2 MB divided by 2 sinks)
        assertThat(getCounterValue(registry,
                "artio_dr_bytes_transferred_total", "sink", "hdfs-dr"))
                .isEqualTo(1_000_000.0);
        assertThat(getCounterValue(registry,
                "artio_dr_bytes_transferred_total", "sink", "s3-cold"))
                .isEqualTo(1_000_000.0);
    }

    @Test
    void observerDoesNotThrowOnNullOutcome() {
        BatchOutcomeObserver obs = new BatchOutcomeObserver(metrics);
        obs.observe(null);   // silent no-op
        // No exception, no counter increment
    }

    @Test
    void observerCountsFailedTasksSeparately() {
        BatchOutcomeObserver obs = new BatchOutcomeObserver(metrics);
        // Batch of 10 tasks, 3 failed
        BatchOutcome partial = new BatchOutcome(
                "b-partial",
                "sales.orders/dt=2026-04-16",
                100L, 110L, 10,
                Instant.now().minusSeconds(2), Instant.now(),
                BatchOutcome.Status.PARTIAL,
                List.of("hdfs-dr"),
                1000L,
                List.of(102L, 105L, 109L),
                "socket timeout",
                null);
        obs.observe(partial);

        // 7 successful + 3 failed copy tasks
        assertThat(getCounterValue(registry,
                "artio_dr_copy_tasks_total", "status", "OK")).isEqualTo(7.0);
        assertThat(getCounterValue(registry,
                "artio_dr_copy_tasks_total", "status", "FAILED")).isEqualTo(3.0);
        assertThat(getCounterValue(registry,
                "artio_dr_batches_total", "status", "PARTIAL")).isEqualTo(1.0);
    }

    @Test
    void countsPlaintextRefusalsFromCompletions() {
        BatchOutcomeObserver obs = new BatchOutcomeObserver(metrics);
        java.util.function.BiFunction<com.xogtatech.artio.dr.common.CopyCompletion.Status, String,
                com.xogtatech.artio.dr.common.CopyCompletion> cc = (status, error) ->
                new com.xogtatech.artio.dr.common.CopyCompletion(
                        1L, status, "HDFS", null, 0L, null, error, Instant.now());
        obs.observeCompletions(List.of(
                cc.apply(com.xogtatech.artio.dr.common.CopyCompletion.Status.FAILED,
                        "PlaintextCopyRefusedException: Sink 'dr': refusing to copy ..."),
                cc.apply(com.xogtatech.artio.dr.common.CopyCompletion.Status.FAILED,
                        "IOException: socket timeout"),
                cc.apply(com.xogtatech.artio.dr.common.CopyCompletion.Status.OK, null)));
        assertThat(registry.getSampleValue("artio_dr_copy_refused_plaintext_total")).isEqualTo(1.0);
        // The ACID series exist at zero before anything is skipped.
        assertThat(getCounterValue(registry, "artio_dr_acid_skipped_total", "stream", "files")).isEqualTo(0.0);
        assertThat(registry.getSampleValue("artio_dr_acid_tables_excluded")).isEqualTo(0.0);
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private static BatchOutcome okOutcome(String id, int taskCount, long bytes) {
        return new BatchOutcome(id, "canon", 1L, 1L, taskCount,
                Instant.now().minusSeconds(1), Instant.now(),
                BatchOutcome.Status.OK,
                List.of("dr-primary"),
                bytes,
                List.of(), null, null);
    }

    private static BatchOutcome failedOutcome(String id, int taskCount) {
        java.util.List<Long> allFailed = new java.util.ArrayList<>();
        for (long i = 1; i <= taskCount; i++) allFailed.add(i);
        return new BatchOutcome(id, "canon", 1L, (long) taskCount, taskCount,
                Instant.now().minusSeconds(1), Instant.now(),
                BatchOutcome.Status.FAILED,
                List.of("dr-primary"),
                0L,
                allFailed, "bulk failure", null);
    }

    private static String scrape(CollectorRegistry registry) throws Exception {
        StringWriter sw = new StringWriter();
        TextFormat.write004(sw, registry.metricFamilySamples());
        return sw.toString();
    }

    private static double getCounterValue(CollectorRegistry registry,
                                           String name,
                                           String labelName,
                                           String labelValue) {
        Double v = registry.getSampleValue(name,
                new String[]{labelName},
                new String[]{labelValue});
        return v != null ? v : 0.0;
    }
}
