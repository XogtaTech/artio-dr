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
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;

/**
 * Derives the canonical path used as the ordering key in the path sequencer.
 *
 * <p>The canonical path is the level of the HDFS namespace at which Artio DR
 * enforces strict FIFO ordering. Events on the same canonical path are serialized;
 * events on different canonical paths run in parallel.
 *
 * <p>Resolution rules:
 * <ul>
 *     <li>CORRELATED events use the HMS event's {@code database.table/partition}
 *         form, which is the most reliable identifier
 *     <li>HDFS_ONLY events derive the path from the HDFS event's path using the
 *         same warehouse-layout heuristic as the correlator (see
 *         {@code EventCorrelator#keyForHdfs})
 *     <li>HMS_ONLY events use the HMS correlation key directly
 *     <li>Events with no extractable canonical path fall back to a sentinel
 *         {@code __unscoped__} bucket — these are rare (database-level DDL,
 *         paths outside the warehouse) and all serialize through one queue
 * </ul>
 *
 * <p>Rationale for unscoped fallback: Principle 1 (DR is an exact mirror) means
 * we never drop events. An HDFS event on {@code /tmp/something.dat} is unusual
 * but we still replicate it. It just doesn't benefit from per-table parallelism.
 */
public final class CanonicalPathResolver {

    public static final String UNSCOPED = "__unscoped__";

    private CanonicalPathResolver() {}

    public static String resolve(CorrelatedEvent event) {
        return switch (event.getForm()) {
            case CORRELATED -> fromHms(event.getHmsEvent());
            case HMS_ONLY   -> fromHms(event.getHmsEvent());
            case HDFS_ONLY  -> fromHdfs(event.getHdfsEvent());
        };
    }

    private static String fromHms(HmsEvent hms) {
        String key = hms.correlationKey();
        return key != null ? key : UNSCOPED;
    }

    /**
     * Derives canonical path from an HDFS event path using warehouse layout.
     * Same logic as the correlator's keyForHdfs — kept as a separate method
     * here to avoid cross-package dependency on the stream package's internals.
     */
    static String fromHdfs(HdfsEvent event) {
        // A RENAME is sequenced by the path it LANDS ON, not the one it came
        // from. Writers stage into a temporary name and rename it into place —
        // `hdfs dfs -put`, DistCp and Hive all use `<name>._COPYING_` or a
        // `_temporary` directory — and those staging paths are normally excluded
        // from replication. Keying on the source would file the rename under the
        // staging path while the overwrite's UNLINK of the clobbered target
        // files under the real one, splitting two operations on a single DR path
        // into separate path groups. Separate groups mature independently, so
        // they reach the dispatcher in separate batches with no ordering between
        // them, and the UNLINK can be applied after the copy it was meant to
        // precede — silently deleting freshly replicated data.
        String path = event.getType() == HdfsEvent.Type.RENAME && event.getDestPath() != null
                ? event.getDestPath()
                : event.getPath();
        if (path == null) return UNSCOPED;

        int dbIdx = path.indexOf(".db/");
        if (dbIdx < 0) return UNSCOPED;

        int dbStart = path.lastIndexOf('/', dbIdx - 1) + 1;
        String db = path.substring(dbStart, dbIdx);

        String afterDb = path.substring(dbIdx + 4);
        if (afterDb.isEmpty()) return UNSCOPED;

        String[] parts = afterDb.split("/");
        if (parts.length == 0) return UNSCOPED;

        StringBuilder key = new StringBuilder(db).append('.').append(parts[0]);
        for (int i = 1; i < parts.length; i++) {
            String p = parts[i];
            if (p.contains("=")) {
                key.append('/').append(p);
            } else {
                break;  // file-name segment — stop
            }
        }
        return key.toString();
    }
}
