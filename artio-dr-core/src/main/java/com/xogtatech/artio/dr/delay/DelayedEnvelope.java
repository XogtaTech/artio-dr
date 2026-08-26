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

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;

/**
 * Internal envelope wrapping a {@link CorrelatedEvent} with its release time.
 *
 * <p>Implements {@link Delayed} so it can live in a {@link java.util.concurrent.DelayQueue},
 * which gives us the exact "release at or after a specific instant" semantics we
 * want for the delay window — no polling, no scanning, and O(log n) insertion.
 *
 * <p>Ordering when multiple events have the same release instant: by txId ascending.
 * This matters only for the final drain step in the per-path sequencer; within the
 * DelayQueue itself ordering is by release time only.
 */
final class DelayedEnvelope implements Delayed {

    final CorrelatedEvent event;
    final Instant         releaseAt;

    DelayedEnvelope(CorrelatedEvent event, Instant releaseAt) {
        this.event     = Objects.requireNonNull(event);
        this.releaseAt = Objects.requireNonNull(releaseAt);
    }

    @Override
    public long getDelay(TimeUnit unit) {
        long remainingMs = releaseAt.toEpochMilli() - System.currentTimeMillis();
        return unit.convert(remainingMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
        if (other instanceof DelayedEnvelope o) {
            int r = this.releaseAt.compareTo(o.releaseAt);
            if (r != 0) return r;
            return Long.compare(this.event.orderingTxId(), o.event.orderingTxId());
        }
        long lhs = this.getDelay(TimeUnit.NANOSECONDS);
        long rhs = other.getDelay(TimeUnit.NANOSECONDS);
        return Long.compare(lhs, rhs);
    }
}
