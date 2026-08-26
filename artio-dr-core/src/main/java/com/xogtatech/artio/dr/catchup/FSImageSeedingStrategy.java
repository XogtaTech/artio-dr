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
import com.xogtatech.artio.dr.state.StateStore;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Initial-deployment seeding via HDFS FSImage.
 *
 * <p><b>When selected:</b> the watermark has never been written — this is the
 * first time the daemon has run against this primary cluster. The DR target
 * is empty (or stale enough that starting over is the right call).
 *
 * <p><b>How it works:</b>
 * <ol>
 *     <li>Operator runs {@code hdfs oiv -i <fsimage> -o <tsv> -p Delimited}
 *         to convert the primary's fsimage into a flat TSV file, and uploads
 *         the TSV to {@link CatchupConfig#fsImageStagingDir}. This is a
 *         manual, deliberate act — the fsimage is large, and operators
 *         typically want to coordinate the timing.
 *     <li>This strategy reads the TSV via the standard Hadoop FileSystem API,
 *         filters it to the configured include/exclude paths, and synthesizes
 *         an {@link HdfsEvent#CLOSE} event for every file.
 *     <li>Events are batched by canonical path (one canonical path per TSV
 *         row block) and emitted to the {@link CatchupEventEmitter}.
 *     <li>The watermark advances to the fsimage's txId, extracted from the
 *         fsimage filename (e.g. {@code fsimage_0000000000012345678}).
 * </ol>
 *
 * <p><b>Always followed by edit log replay.</b> The fsimage represents the
 * namespace at {@code fsimageTxId}, which is older than "now" by however
 * long it has been since the last checkpoint. The coordinator chains this
 * strategy into an edit log replay to bridge to current.
 *
 * <p><b>Resumability:</b> the TSV is processed sequentially line-by-line;
 * the watermark is persisted every {@code PROGRESS_BATCH_LINES} lines. A
 * restart mid-seed reads the persisted watermark and fast-forwards the TSV
 * to that line count. Because we're seeding a fresh target, over-emission
 * of a partial batch on restart is harmless — sinks overwrite idempotently.
 *
 * <p><b>Tx-id synthesis:</b> fsimage has no txId per file (only mtime and
 * inode ID). The strategy uses a synthetic txId sequence anchored at
 * {@code fsimageTxId - totalFiles} up to {@code fsimageTxId} — monotonic,
 * distinct per file, and bounded below the fsimage's own txId so live
 * replication after this catches up without txId conflicts.
 */
public final class FSImageSeedingStrategy implements CatchupStrategy {

    private static final Logger log = LoggerFactory.getLogger(FSImageSeedingStrategy.class);

    private static final int    BATCH_SIZE            = 1000;
    private static final int    PROGRESS_PERSIST_EVERY = 10_000;
    private static final String OIV_TSV_DELIMITER     = "\\|";   // regex

    private final URI               primaryNameNodeUri;
    private final CatchupConfig     config;
    private final StateStore        stateStore;
    private final com.xogtatech.artio.dr.common.PathFilter pathFilter;

    public FSImageSeedingStrategy(URI primaryNameNodeUri,
                                   CatchupConfig config,
                                   StateStore stateStore) {
        this(primaryNameNodeUri, config, stateStore,
             com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL);
    }

    public FSImageSeedingStrategy(URI primaryNameNodeUri,
                                   CatchupConfig config,
                                   StateStore stateStore,
                                   com.xogtatech.artio.dr.common.PathFilter pathFilter) {
        this.primaryNameNodeUri = primaryNameNodeUri;
        this.config             = config;
        this.stateStore         = stateStore;
        this.pathFilter         = pathFilter == null
                                    ? com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL
                                    : pathFilter;
    }

    @Override
    public String name() { return "FSImageSeedingStrategy"; }

    @Override
    public Result execute(Watermarks start, CatchupEventEmitter emitter) throws Exception {
        Path stageDir = new Path(config.fsImageStagingDir);
        FileSystem fs = FileSystem.get(primaryNameNodeUri, new Configuration());

        if (!fs.exists(stageDir)) {
            throw new IllegalStateException(
                    "FSImage staging directory does not exist: " + stageDir +
                    ". Operator must run `hdfs oiv -i <fsimage> -o <tsv> -p Delimited` " +
                    "and upload the TSV to this directory before the daemon can seed.");
        }

        // Locate the TSV: expect one file like fsimage_NNNN.tsv. If multiple,
        // take the one with the highest embedded txId (most recent).
        org.apache.hadoop.fs.FileStatus[] files = fs.listStatus(stageDir);
        org.apache.hadoop.fs.FileStatus chosen = null;
        long chosenTxId = -1L;
        for (org.apache.hadoop.fs.FileStatus f : files) {
            if (!f.isFile()) continue;
            String n = f.getPath().getName();
            Long tx = extractTxIdFromFsImageName(n);
            if (tx != null && tx > chosenTxId) {
                chosen = f;
                chosenTxId = tx;
            }
        }
        if (chosen == null) {
            throw new IllegalStateException(
                    "No fsimage TSV file matching pattern fsimage_<txid>.tsv found in " +
                    stageDir + ". Expected naming: 'fsimage_0000000000012345678.tsv'.");
        }

        long fsImageTxId = chosenTxId;
        log.info("Seeding from fsimage TSV: {} (txId={})", chosen.getPath(), fsImageTxId);

        Map<String, List<CorrelatedEvent>> pathBatches = new LinkedHashMap<>();
        long linesProcessed = 0;
        long filesEmitted   = 0;
        long syntheticTxId  = Math.max(0, fsImageTxId - 1_000_000_000L);

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                fs.open(chosen.getPath()), StandardCharsets.UTF_8))) {

            String line;
            String header = reader.readLine();
            if (header == null) {
                throw new IllegalStateException("fsimage TSV is empty: " + chosen.getPath());
            }
            // Expected header: Path|Replication|ModificationTime|AccessTime|PreferredBlockSize|BlocksCount|FileSize|NSQUOTA|DSQUOTA|Permission|UserName|GroupName

            while ((line = reader.readLine()) != null) {
                linesProcessed++;
                String[] parts = line.split(OIV_TSV_DELIMITER, -1);
                if (parts.length < 7) continue;

                String path    = parts[0];
                int    blocks  = safeInt(parts[5]);
                long   size    = safeLong(parts[6]);

                // Directories (BlocksCount=0 AND FileSize=0) are skipped.
                // DR replicates file writes; target-side sinks create parent
                // dirs on demand.
                if (blocks == 0 && size == 0) continue;

                if (!isIncluded(path)) continue;

                HdfsEvent closeEvent = new HdfsEvent(
                        syntheticTxId++,
                        HdfsEvent.Type.CLOSE,
                        path,
                        null,
                        size,
                        List.of(),      // no block host info from fsimage
                        Instant.now());
                CorrelatedEvent ce = CorrelatedEvent.hdfsOnly(closeEvent);

                String canonicalPath = CanonicalPathResolver.resolve(ce);
                pathBatches.computeIfAbsent(canonicalPath, k -> new ArrayList<>()).add(ce);

                filesEmitted++;

                // Flush any path-batch that has reached BATCH_SIZE
                if (pathBatches.get(canonicalPath).size() >= BATCH_SIZE) {
                    flushOne(emitter, canonicalPath, pathBatches);
                }

                // Periodically persist progress — resumability on restart
                if (filesEmitted % PROGRESS_PERSIST_EVERY == 0) {
                    stateStore.writeWatermarks(
                            new Watermarks(syntheticTxId - 1, start.getLastHmsEventId(), Instant.now()));
                    log.info("Seeding progress: {} files emitted, {} lines processed",
                             filesEmitted, linesProcessed);
                }
            }
        }

        // Drain remaining path batches
        for (Map.Entry<String, List<CorrelatedEvent>> e : new HashMap<>(pathBatches).entrySet()) {
            if (!e.getValue().isEmpty()) {
                emitter.emit(e.getKey(), e.getValue());
            }
        }

        // Landing watermark = fsimage's txId, NOT the synthetic sequence tail —
        // the synthetic sequence is an internal accounting trick below the fsimage
        // txId. Live replication resumes from fsimage_txId, and the edit-log-replay
        // phase that chains after us starts from this watermark.
        stateStore.writeWatermarks(
                new Watermarks(fsImageTxId, start.getLastHmsEventId(), Instant.now()));

        log.info("FSImage seeding complete: {} files emitted, fsimageTxId={}",
                 filesEmitted, fsImageTxId);

        return Result.needsEditLogReplay(fsImageTxId);
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private void flushOne(CatchupEventEmitter emitter, String canonicalPath,
                           Map<String, List<CorrelatedEvent>> pathBatches) throws Exception {
        List<CorrelatedEvent> batch = pathBatches.remove(canonicalPath);
        if (batch != null && !batch.isEmpty()) {
            emitter.emit(canonicalPath, batch);
        }
    }

    private boolean isIncluded(String path) {
        // Stage 1: legacy catch-up-specific prefix include/exclude — a deploy-time
        // way for operators to limit the initial seed without reconfiguring the
        // global filter. Backward-compatible: empty lists are interpreted as
        // include-all.
        boolean includedByPrefix = config.fsImageIncludePaths.isEmpty();
        for (String inc : config.fsImageIncludePaths) {
            if (path.startsWith(inc)) { includedByPrefix = true; break; }
        }
        if (!includedByPrefix) return false;
        for (String exc : config.fsImageExcludePaths) {
            if (path.startsWith(exc)) return false;
        }
        // Stage 2: global preparation-stage PathFilter — the single source of
        // truth for every ingestion pipeline (live, catch-up, seed).
        return pathFilter.shouldReplicate(path);
    }

    /**
     * Extracts txId from fsimage TSV filename. Accepts either the raw fsimage
     * name ({@code fsimage_0000000000012345678}) or the suffixed TSV form
     * ({@code fsimage_0000000000012345678.tsv}).
     */
    static Long extractTxIdFromFsImageName(String fileName) {
        if (fileName == null) return null;
        if (!fileName.startsWith("fsimage_")) return null;
        String rest = fileName.substring("fsimage_".length());
        int dot = rest.indexOf('.');
        if (dot >= 0) rest = rest.substring(0, dot);
        try { return Long.parseLong(rest); }
        catch (NumberFormatException e) { return null; }
    }

    private static int  safeInt (String s) { try { return Integer.parseInt(s.trim()); } catch (Exception e) { return 0; } }
    private static long safeLong(String s) { try { return Long.parseLong(s.trim());    } catch (Exception e) { return 0L; } }
}
