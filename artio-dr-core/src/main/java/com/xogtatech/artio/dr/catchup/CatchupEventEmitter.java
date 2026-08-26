/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.common.CorrelatedEvent;

import java.util.List;

/**
 * Channel that catch-up strategies use to feed events into the
 * {@code SparkCopyDispatcher}.
 *
 * <p>Emits are <b>direct</b> — they bypass the {@code DelayBuffer} entirely.
 * This is intentional:
 * <ul>
 *     <li>Events coming out of fsimage/edit-log sources are already in txId
 *         order; there is nothing for the delay buffer to reorder.
 *     <li>Catch-up wants to drain as fast as the dispatcher can run, not wait
 *         for a 5-minute delay window per path group.
 * </ul>
 *
 * <p>Strategies are expected to batch events by canonical path before emitting,
 * which lets the dispatcher treat each emission as a normal {@code emit} call
 * with full per-path semantics.
 *
 * <p>Thread-safety: implementations must accept concurrent calls from strategy
 * worker threads. In practice the default implementation is a simple forward
 * to {@code SparkCopyDispatcher.emit}, which is itself serialized on the
 * dispatcher side.
 */
@FunctionalInterface
public interface CatchupEventEmitter {

    /**
     * Emit a batch of correlated events for a canonical path. Equivalent in
     * effect to the live pipeline's
     * {@code PathGroupEmitter.emit(canonicalPath, events)}.
     *
     * @param canonicalPath logical table/partition key (e.g. {@code "sales.orders/dt=2026-04-16"})
     * @param events        events in txId order
     */
    void emit(String canonicalPath, List<CorrelatedEvent> events) throws Exception;
}
