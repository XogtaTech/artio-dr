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

import com.xogtatech.artio.dr.common.BatchOutcome;
import com.xogtatech.artio.dr.daemon.ActiveComponent;

/**
 * Fire-and-forget sink for audit records.
 *
 * <p>Called from the dispatcher on the hot path after each batch completes.
 * Implementations MUST return quickly — typically by enqueuing to an internal
 * async buffer. Blocking here adds latency to the DR pipeline, which is
 * unacceptable.
 *
 * <p>Implementations:
 * <ul>
 *     <li>{@code JdbcAuditWriter}  — production audit to Postgres/MySQL/Oracle/SQL Server
 *     <li>{@code NoOpAuditWriter}  — used when {@code audit.enabled = false}
 *     <li>{@code RecordingAuditWriter} — test-only; captures emissions for assertions
 * </ul>
 *
 * <p><b>Failure semantics:</b> audit MUST NEVER block DR. A database outage,
 * schema mismatch, or permission error in the audit layer causes metric
 * increments and log warnings — NOT pipeline stalls. The async buffer's
 * overflow policy (DROP_OLDEST by default) implements this guarantee.
 */
public interface AuditWriter extends ActiveComponent {

    /**
     * Record a batch outcome. Returns immediately. May silently drop the
     * record if the internal buffer is saturated — this is the correct
     * degraded behaviour, not a bug.
     */
    void write(BatchOutcome outcome);

    // ── Metrics access (for Prometheus exposure in Drop 8) ─────────────────

    long getQueueDepth();
    long getRowsWrittenTotal();
    long getRowsDroppedTotal();
    long getFlushFailuresTotal();
    long getLastSuccessfulFlushEpochMs();
    boolean isDbHealthy();
}
