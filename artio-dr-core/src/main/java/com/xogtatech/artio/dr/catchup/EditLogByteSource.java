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

import com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord;

import java.util.List;

/**
 * Source of HDFS edit log segment bytes.
 *
 * <p>Two implementations exist:
 * <ul>
 *     <li>{@link StandbyNnEditLogSource} — default. Reads {@code edits_NNNN-MMMM}
 *         files from the Standby NameNode's {@code current/} directory, accessed
 *         via ordinary Hadoop {@code FileSystem} calls (requires operator to have
 *         made the standby's edits directory readable to the daemon, typically
 *         via NFS mount or as an HDFS path with appropriate ACLs). Robust,
 *         operationally clean, uses fully public API.
 *
 *     <li>{@link JnRpcEditLogSource} — advanced opt-in. Talks to JournalNodes
 *         directly via {@code QJournalProtocol} RPC. Uses Hadoop's
 *         {@code @Private} API surface, so minor Hadoop version upgrades may
 *         require this class to be re-validated. Available for sites without
 *         a readable Standby NN edits directory.
 * </ul>
 *
 * <p>Both implementations produce the same output: a manifest of available
 * segments followed by per-segment parsed record lists. The
 * {@link EditLogReplayStrategy} treats them interchangeably.
 */
public interface EditLogByteSource extends AutoCloseable {

    /**
     * Ask the source what segments it has starting at or above {@code fromTxId}.
     * Segments are returned in ascending txId order.
     *
     * <p>If the source has no segments covering the requested range (retention
     * exhausted), returns an empty list. The caller — {@code EditLogReplayStrategy}
     * — takes this as a signal to escalate to DistCp.
     */
    List<Segment> manifest(long fromTxId) throws Exception;

    /**
     * Fetch a segment's bytes and parse them into {@link EditRecord}s.
     *
     * <p>Records are returned in txId order (the order they appear in the
     * segment file). Opcodes the daemon doesn't care about
     * ({@code OP_SET_QUOTA}, {@code OP_SET_XATTR}, etc.) are already filtered
     * out by the parser — the result list contains only records the replay
     * strategy can act on.
     */
    List<EditRecord> fetchAndParse(Segment segment) throws Exception;

    @Override
    default void close() { /* default: no resources to release */ }

    /** Metadata for one finalized segment. */
    final class Segment {
        public final long   firstTxId;
        public final long   lastTxId;
        /** Opaque locator the byte source uses to fetch the segment. */
        public final String locator;

        public Segment(long firstTxId, long lastTxId, String locator) {
            this.firstTxId = firstTxId;
            this.lastTxId  = lastTxId;
            this.locator   = locator;
        }

        public long txCount() { return lastTxId - firstTxId + 1; }

        @Override public String toString() {
            return "Segment[" + firstTxId + ".." + lastTxId + " @ " + locator + "]";
        }
    }
}
