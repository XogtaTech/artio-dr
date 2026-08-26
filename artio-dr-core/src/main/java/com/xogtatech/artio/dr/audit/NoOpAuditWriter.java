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

/**
 * No-op {@link AuditWriter} used when {@code audit.enabled = false}.
 *
 * <p>Counts invocations so {@link #getRowsWrittenTotal()} reflects activity
 * even without persistence — useful for smoke-testing that the dispatcher
 * path is firing as expected. All other metrics stay at zero.
 */
public final class NoOpAuditWriter implements AuditWriter {

    private final java.util.concurrent.atomic.AtomicLong invocations =
            new java.util.concurrent.atomic.AtomicLong();

    @Override public String name() { return "NoOpAuditWriter"; }
    @Override public void start() { /* nothing */ }
    @Override public void stop()  { /* nothing */ }

    @Override public void write(BatchOutcome outcome) { invocations.incrementAndGet(); }

    @Override public long getQueueDepth()                 { return 0L; }
    @Override public long getRowsWrittenTotal()           { return invocations.get(); }
    @Override public long getRowsDroppedTotal()           { return 0L; }
    @Override public long getFlushFailuresTotal()         { return 0L; }
    @Override public long getLastSuccessfulFlushEpochMs() { return 0L; }
    @Override public boolean isDbHealthy()                { return true; }
}
