/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.common;

import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * Wraps event consumers with {@link PathFilter} so that any event whose
 * path is not included is silently dropped at the earliest possible point
 * in the pipeline.
 *
 * <p>Wrapping happens at the daemon assembly site — the event sources
 * themselves (InotifyEventSource, EditLogEventSource, HmsEventStream) are
 * never aware the filter exists. The filtered consumers conform to the same
 * {@code Consumer<HdfsEvent>} / {@code Consumer<HmsEvent>} interface the
 * sources have always been given.
 *
 * <p>Dropped events are counted via the supplied {@link LongAdder} so
 * operators can see the filter is working (via the
 * {@code artio_dr_events_filtered_total} Prometheus counter which mirrors
 * the adder).
 */
public final class FilteringEventSinks {

    private FilteringEventSinks() {}

    /**
     * Extract a path from an {@link HmsEvent} for filter evaluation. HMS
     * events vary by type:
     * <ul>
     *     <li>CREATE_TABLE / ALTER_TABLE / DROP_TABLE — table-level; we fall
     *         back to {@code /{database}/{table}} for filtering purposes.</li>
     *     <li>ADD_PARTITION / ALTER_PARTITION / DROP_PARTITION — we use
     *         {@code /{database}/{table}/{partitionSpec}} so per-partition
     *         filtering (e.g. exclude {@code dt=2024-01-01}) is possible.</li>
     *     <li>CREATE_DATABASE / DROP_DATABASE — use {@code /{database}}.</li>
     *     <li>INSERT / OTHER — these are informational; we filter them on
     *         the same {@code /{database}/{table}} key as the enclosing
     *         table.</li>
     * </ul>
     *
     * <p>This gives operators a uniform namespace in the filter config:
     * {@code /sales/orders/&#42;&#42;} matches ANY event touching
     * {@code sales.orders}, be it HDFS or HMS. That uniformity is the whole
     * point of filtering at the preparation stage.
     */
    public static String toFilterablePath(HmsEvent event) {
        if (event == null) return null;
        StringBuilder sb = new StringBuilder(64);
        sb.append('/');
        if (event.getDatabase() != null) sb.append(event.getDatabase());
        if (event.getTable() != null) sb.append('/').append(event.getTable());
        if (event.getPartitionSpec() != null && !event.getPartitionSpec().isEmpty()) {
            sb.append('/').append(event.getPartitionSpec());
        }
        return sb.toString();
    }

    /**
     * Wrap a downstream {@code Consumer<HdfsEvent>} with filter enforcement.
     * When the filter is {@link PathFilter#ALLOW_ALL}, returns the original
     * consumer unmodified — zero overhead on the default path.
     */
    public static Consumer<HdfsEvent> hdfsFiltering(
            Consumer<HdfsEvent> downstream, PathFilter filter, LongAdder droppedCounter) {
        if (filter == null || filter.isAllowAll()) return downstream;
        return ev -> {
            if (ev == null) return;
            // RENAME is tricky — the source path may be included while the
            // destination is excluded, or vice versa. We include the event if
            // EITHER path survives the filter, because:
            //   - src excluded, dst included: operator is moving data INTO the
            //     replicated scope; we need the rename to land it.
            //   - src included, dst excluded: operator is moving data OUT of
            //     the replicated scope; we need the rename to delete on DR
            //     (source side).
            // The replay logic on DR handles the missing-side gracefully.
            String primary = ev.getPath();
            boolean keep = filter.shouldReplicate(primary);
            if (!keep && ev.getType() == HdfsEvent.Type.RENAME && ev.getDestPath() != null) {
                keep = filter.shouldReplicate(ev.getDestPath());
            }
            if (keep) downstream.accept(ev);
            else if (droppedCounter != null) droppedCounter.increment();
        };
    }

    /** Wrap a downstream {@code Consumer<HmsEvent>} with filter enforcement. */
    public static Consumer<HmsEvent> hmsFiltering(
            Consumer<HmsEvent> downstream, PathFilter filter, LongAdder droppedCounter) {
        if (filter == null || filter.isAllowAll()) return downstream;
        return ev -> {
            if (ev == null) return;
            String path = toFilterablePath(ev);
            if (filter.shouldReplicate(path)) downstream.accept(ev);
            else if (droppedCounter != null) droppedCounter.increment();
        };
    }
}
