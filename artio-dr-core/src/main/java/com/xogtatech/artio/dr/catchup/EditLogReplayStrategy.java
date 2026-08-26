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
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.delay.CanonicalPathResolver;
import com.xogtatech.artio.dr.source.EditLogOp;
import com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord;
import com.xogtatech.artio.dr.state.StateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Replays finalized edit log segments from a given watermark up to the current txId.
 *
 * <p>This is the primary catch-up mechanism — used whenever the daemon has a
 * persisted watermark and that watermark is still within the retention window
 * of at least one edit log source (Standby NameNode local directory by
 * default, JournalNode RPC as an advanced opt-in).
 *
 * <p><b>Algorithm:</b>
 * <ol>
 *     <li>Ask the {@link EditLogByteSource} for the segment manifest from
 *         {@code watermark} forward
 *     <li>If no segments cover the watermark: return
 *         {@code Result.needsDistCpRescue} — retention has been exhausted at
 *         this source; the coordinator may escalate
 *     <li>For each segment in order:
 *         <ol type="a">
 *             <li>Fetch the segment bytes (may stream or download to a local tmp file)
 *             <li>Parse the segment into {@link EditLogOp} records via the
 *                 existing {@code QjmJournalNodeReader} plumbing (which wraps
 *                 Hadoop's {@code FSEditLogLoader}/{@code EditLogInputStream})
 *             <li>Translate replication-relevant ops into {@link HdfsEvent}s
 *             <li>Batch events by canonical path, emit to the dispatcher
 *             <li>Advance the watermark to the segment's lastTxId
 *         </ol>
 *     <li>After the last segment: return {@code Result.done(currentTxId)}
 * </ol>
 *
 * <p><b>No DelayBuffer.</b> Edit log ops are already in strict txId order,
 * so events go directly to the dispatcher via the emitter. This also lets
 * catch-up drain as fast as the dispatcher can handle, instead of waiting
 * 5 minutes per path group.
 *
 * <p><b>Resumability.</b> The watermark persists at the end of each segment.
 * A crash mid-segment re-fetches and re-parses that one segment on restart —
 * at most a few hundred MB and a few seconds of work.
 */
public final class EditLogReplayStrategy implements CatchupStrategy {

    private static final Logger log = LoggerFactory.getLogger(EditLogReplayStrategy.class);

    /** Fires {@code emit()} once this many events accumulate for a single canonical path. */
    private static final int BATCH_SIZE = 1000;

    private final EditLogByteSource byteSource;
    private final StateStore        stateStore;
    private final String            sourceLabel;   // for logs/metrics
    private final com.xogtatech.artio.dr.common.PathFilter pathFilter;

    public EditLogReplayStrategy(EditLogByteSource byteSource,
                                  StateStore stateStore,
                                  String sourceLabel) {
        this(byteSource, stateStore, sourceLabel,
             com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL);
    }

    public EditLogReplayStrategy(EditLogByteSource byteSource,
                                  StateStore stateStore,
                                  String sourceLabel,
                                  com.xogtatech.artio.dr.common.PathFilter pathFilter) {
        this.byteSource  = Objects.requireNonNull(byteSource);
        this.stateStore  = Objects.requireNonNull(stateStore);
        this.sourceLabel = Objects.requireNonNull(sourceLabel);
        this.pathFilter  = pathFilter == null
                            ? com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL
                            : pathFilter;
    }

    @Override
    public String name() { return "EditLogReplayStrategy[" + sourceLabel + "]"; }

    @Override
    public Result execute(Watermarks start, CatchupEventEmitter emitter) throws Exception {
        long fromTxId = start.getLastHdfsTxId();
        log.info("Edit log replay starting from txId={} via {}", fromTxId, sourceLabel);

        List<EditLogByteSource.Segment> segments = byteSource.manifest(fromTxId);
        if (segments.isEmpty()) {
            log.warn("Edit log source {} has no segments covering txId>={}; " +
                     "retention exhausted at this source — escalating to DistCp rescue",
                     sourceLabel, fromTxId);
            return Result.needsDistCpRescue(fromTxId);
        }

        // Detect gap at the start — if the lowest available segment starts
        // strictly above the watermark, we've lost the intervening txs.
        long firstAvailableTxId = segments.get(0).firstTxId;
        if (firstAvailableTxId > fromTxId + 1) {
            log.warn("Edit log source {} earliest segment starts at txId={}, " +
                     "but watermark is at {}; escalating to DistCp rescue.",
                     sourceLabel, firstAvailableTxId, fromTxId);
            return Result.needsDistCpRescue(fromTxId);
        }

        long lastTxIdProcessed = fromTxId;
        long eventsEmitted     = 0L;
        long segmentsProcessed = 0L;

        for (EditLogByteSource.Segment seg : segments) {
            if (seg.lastTxId <= fromTxId) continue;  // skip fully-below-watermark segments

            log.info("Replaying segment [{}, {}] ({} txs)",
                     seg.firstTxId, seg.lastTxId, seg.lastTxId - seg.firstTxId + 1);

            List<EditRecord> ops = byteSource.fetchAndParse(seg);

            Map<String, List<CorrelatedEvent>> pathBatches = new LinkedHashMap<>();
            for (EditRecord op : ops) {
                if (op.txId <= fromTxId) continue;  // replay skip for resumed segments

                HdfsEvent h = translate(op);
                if (h == null) continue;
                if (!passesFilter(h)) continue;

                CorrelatedEvent ce = CorrelatedEvent.hdfsOnly(h);
                String canonicalPath = CanonicalPathResolver.resolve(ce);
                pathBatches.computeIfAbsent(canonicalPath, k -> new ArrayList<>()).add(ce);
                eventsEmitted++;

                List<CorrelatedEvent> bucket = pathBatches.get(canonicalPath);
                if (bucket.size() >= BATCH_SIZE) {
                    emitter.emit(canonicalPath, bucket);
                    pathBatches.put(canonicalPath, new ArrayList<>());
                }
            }
            // Drain remaining partial batches for this segment
            for (Map.Entry<String, List<CorrelatedEvent>> e : pathBatches.entrySet()) {
                if (!e.getValue().isEmpty()) emitter.emit(e.getKey(), e.getValue());
            }

            // Segment fully drained — persist watermark
            lastTxIdProcessed = seg.lastTxId;
            stateStore.writeWatermarks(
                    new Watermarks(lastTxIdProcessed, start.getLastHmsEventId(), Instant.now()));
            segmentsProcessed++;

            log.info("Segment replay complete: [{}, {}]. Running totals: segments={}, events={}.",
                     seg.firstTxId, seg.lastTxId, segmentsProcessed, eventsEmitted);
        }

        log.info("Edit log replay complete from {}: {} segments, {} events emitted, watermark at txId={}",
                 sourceLabel, segmentsProcessed, eventsEmitted, lastTxIdProcessed);
        return Result.done(lastTxIdProcessed);
    }

    /**
     * Translate a replication-relevant {@link EditRecord} into an {@link HdfsEvent}.
     * Returns null for ops that do not produce a DR-relevant event (permission
     * changes, metadata-only ops that didn't touch file content, etc.).
     */
    /**
     * Apply the global path filter to a translated HDFS event. RENAME events
     * pass if EITHER src or dst is in scope — matching {@code FilteringEventSinks.hdfsFiltering}
     * semantics on the live path. This is critical: the catch-up replay
     * MUST make the same include/exclude decision as live replication would
     * have, otherwise a daemon outage that spans filter-sensitive renames
     * produces divergent DR state.
     */
    private boolean passesFilter(HdfsEvent h) {
        if (pathFilter.isAllowAll()) return true;
        boolean keep = pathFilter.shouldReplicate(h.getPath());
        if (!keep && h.getType() == HdfsEvent.Type.RENAME && h.getDestPath() != null) {
            keep = pathFilter.shouldReplicate(h.getDestPath());
        }
        return keep;
    }

    static HdfsEvent translate(EditRecord op) {
        EditLogOp kind = EditLogOp.fromCode(op.opcode);
        if (kind == null) return null;  // unrecognized opcode — skip

        switch (kind) {
            case OP_CLOSE:
                return new HdfsEvent(op.txId, HdfsEvent.Type.CLOSE,
                        op.path, null, op.fileSize,
                        List.of(), Instant.now());

            case OP_DELETE:
                return new HdfsEvent(op.txId, HdfsEvent.Type.UNLINK,
                        op.path, null, -1L,
                        List.of(), Instant.now());

            case OP_RENAME:
            case OP_RENAME_OLD:
                return new HdfsEvent(op.txId, HdfsEvent.Type.RENAME,
                        op.path, op.dstPath, -1L,
                        List.of(), Instant.now());

            case OP_MKDIR:
                return new HdfsEvent(op.txId, HdfsEvent.Type.CREATE,
                        op.path, null, -1L,
                        List.of(), Instant.now());

            case OP_TRUNCATE:
                // Converges by re-copying the shortened file.
                return new HdfsEvent(op.txId, HdfsEvent.Type.TRUNCATE,
                        op.path, null, op.fileSize,
                        List.of(), Instant.now());

            // OP_ADD is when a file is first created (still open for writes).
            // We wait for OP_CLOSE to trigger the copy.
            // OP_APPEND, OP_SET_REPLICATION, OP_SET_PERMISSIONS, OP_SET_OWNER,
            // OP_TIMES are metadata-only — ignored for DR purposes.
            case OP_ADD:
            case OP_APPEND:
            case OP_SET_REPLICATION:
            case OP_SET_PERMISSIONS:
            case OP_SET_OWNER:
            case OP_TIMES:
            default:
                return null;
        }
    }
}
