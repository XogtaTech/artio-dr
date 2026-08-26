/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.dispatch;

import com.xogtatech.artio.dr.common.CopyTask;
import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;

import java.util.ArrayList;
import java.util.List;

/**
 * Pure-function translator from {@link CorrelatedEvent} to {@link CopyTask}.
 *
 * <p>Called by the {@code SparkCopyDispatcher} when a path group is emitted
 * from the delay buffer. The dispatcher hands the resulting {@code CopyTask}
 * list directly to Spark via {@code sc.parallelize()} — no intermediate JSON
 * files, no HDFS round-trip.
 *
 * <p>Translation rules mirror the intent of the prior {@code TaskWriter}:
 * <ul>
 *     <li>{@code HDFS CLOSE}            → {@code COPY}
 *     <li>{@code HDFS UNLINK}           → {@code DELETE}
 *     <li>{@code HDFS RENAME}           → {@code RENAME}
 *     <li>{@code HDFS CREATE} on dir    → {@code MKDIR}
 *     <li>{@code HDFS CREATE} on file   → ignored (wait for CLOSE)
 *     <li>{@code HDFS APPEND}           → ignored (wait for subsequent CLOSE)
 *     <li>{@code HDFS METADATA}         → SET_ATTRS (re-stamp perms/owner/times on target)
 *     <li>{@code HDFS TRUNCATE}         → COPY (re-copy shortened file)
 *     <li>{@code HMS_ONLY}              → no copy task (metadata replay, separate sink)
 * </ul>
 */
public final class CopyTaskTranslator {

    /**
     * The global path filter, injected once at daemon assembly. Needed here
     * because RENAME events crossing the filter boundary must be TRANSLATED,
     * not passed through:
     * <ul>
     *   <li>move INTO scope (src excluded, dst included): the src never
     *       existed on DR, so a RENAME would fail — emit a COPY of dst.</li>
     *   <li>move OUT of scope (src included, dst excluded): a RENAME would
     *       land the data at an excluded path on DR — emit a DELETE of src.</li>
     *   <li>both in scope: plain RENAME as before.</li>
     * </ul>
     */
    private static volatile com.xogtatech.artio.dr.common.PathFilter pathFilter =
            com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL;

    /** Inject the global filter. Called once from DaemonLifecycle before dispatch starts. */
    public static void setPathFilter(com.xogtatech.artio.dr.common.PathFilter f) {
        pathFilter = (f == null) ? com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL : f;
    }

    private CopyTaskTranslator() {}

    public static List<CopyTask> translate(String canonicalPath, List<CorrelatedEvent> events) {
        List<CopyTask> tasks = new ArrayList<>(events.size());
        for (CorrelatedEvent ce : events) {
            CopyTask t = translateOne(ce, canonicalPath);
            if (t != null) tasks.add(t);
        }
        return tasks;
    }

    private static CopyTask translateOne(CorrelatedEvent ce, String canonicalPath) {
        switch (ce.getForm()) {
            case HDFS_ONLY:
            case CORRELATED:
                return translateHdfs(ce.getHdfsEvent(), ce.getHmsEvent(), canonicalPath);
            case HMS_ONLY:
            default:
                return null;
        }
    }

    private static CopyTask translateHdfs(HdfsEvent h, HmsEvent m, String canonicalPath) {
        if (h == null) return null;

        String db       = m != null ? m.getDatabase()      : extractDbFromCanonical(canonicalPath);
        String table    = m != null ? m.getTable()         : extractTableFromCanonical(canonicalPath);
        String partSpec = m != null ? m.getPartitionSpec() : null;

        switch (h.getType()) {
            case CLOSE:
                return new CopyTask(
                        h.getTxId(), CopyTask.Op.COPY,
                        h.getPath(), null,
                        h.getFileSize(), h.getBlockHosts(),
                        canonicalPath, db, table, partSpec);

            case UNLINK:
                return new CopyTask(
                        h.getTxId(), CopyTask.Op.DELETE,
                        h.getPath(), null,
                        -1, List.of(),
                        canonicalPath, db, table, partSpec);

            case RENAME: {
                boolean srcInScope = pathFilter.shouldReplicate(h.getPath());
                boolean dstInScope = pathFilter.shouldReplicate(h.getDestPath());
                if (srcInScope && dstInScope) {
                    return new CopyTask(
                            h.getTxId(), CopyTask.Op.RENAME,
                            h.getPath(), h.getDestPath(),
                            -1, List.of(),
                            canonicalPath, db, table, partSpec);
                }
                if (!srcInScope && dstInScope) {
                    // Move INTO scope: src never existed on DR, and dst may be
                    // a directory. Emit SUBTREE_SYNC — expanded on the control
                    // plane into per-file COPYs (see Op.SUBTREE_SYNC javadoc).
                    return new CopyTask(
                            h.getTxId(), CopyTask.Op.SUBTREE_SYNC,
                            h.getDestPath(), null,
                            -1, List.of(),
                            canonicalPath, db, table, partSpec);
                }
                if (srcInScope) {
                    // Move OUT of scope: remove from DR; the data's new home
                    // is excluded by operator policy.
                    return new CopyTask(
                            h.getTxId(), CopyTask.Op.DELETE,
                            h.getPath(), null,
                            -1, List.of(),
                            canonicalPath, db, table, partSpec);
                }
                // Neither side in scope — the preparation-stage filter should
                // have dropped this; translate defensively to nothing.
                return null;
            }

            case TRUNCATE:
                // Truncate converges by re-copying the shortened file.
                return new CopyTask(
                        h.getTxId(), CopyTask.Op.COPY,
                        h.getPath(), null,
                        h.getFileSize(), List.of(),
                        canonicalPath, db, table, partSpec);

            case METADATA:
                // Re-stamp current source attributes onto the same target path.
                return new CopyTask(
                        h.getTxId(), CopyTask.Op.SET_ATTRS,
                        h.getPath(), null,
                        -1, List.of(),
                        canonicalPath, db, table, partSpec);

            case CREATE:
                if (looksLikeDirectory(h.getPath())) {
                    return new CopyTask(
                            h.getTxId(), CopyTask.Op.MKDIR,
                            null, h.getPath(),
                            -1, List.of(),
                            canonicalPath, db, table, partSpec);
                }
                return null;

            case APPEND:
            case UNKNOWN:
            default:
                return null;
        }
    }

    private static boolean looksLikeDirectory(String path) {
        if (path == null) return false;
        int lastSlash = path.lastIndexOf('/');
        String leaf = lastSlash < 0 ? path : path.substring(lastSlash + 1);
        if (leaf.contains("=")) return true;
        return !leaf.contains(".");
    }

    private static String extractDbFromCanonical(String canonicalPath) {
        if (canonicalPath == null) return null;
        int dot = canonicalPath.indexOf('.');
        return dot > 0 ? canonicalPath.substring(0, dot) : null;
    }

    private static String extractTableFromCanonical(String canonicalPath) {
        if (canonicalPath == null) return null;
        int dot = canonicalPath.indexOf('.');
        if (dot < 0) return null;
        int slash = canonicalPath.indexOf('/', dot);
        return slash < 0 ? canonicalPath.substring(dot + 1) : canonicalPath.substring(dot + 1, slash);
    }
}
