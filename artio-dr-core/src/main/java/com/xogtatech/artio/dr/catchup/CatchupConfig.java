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

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Configuration for the three-path catch-up subsystem.
 *
 * <p>This is loaded from the YAML {@code catchup:} section and handed to the
 * {@link CatchupCoordinator} at daemon startup. The coordinator uses it both
 * to make the strategy-decision and to parameterize whichever strategy fires.
 *
 * <pre>{@code
 * catchup:
 *   fsimage:
 *     stagingDir:        /artio-dr/seed-stage
 *     includePaths:      [/warehouse, /user/hive/warehouse]
 *     excludePaths:      [/tmp, /user/hive/warehouse/_temporary]
 *     ingestionMappers:  50
 *   editLog:
 *     source:            STANDBY_NN_DIR   # or JN_RPC
 *     standbyNameNodeEditsDir: hdfs://standby-nn/dfs/nn/current
 *     journalNodes:      [jn-01:8485, jn-02:8485, jn-03:8485]
 *     stagingDir:        /artio-dr/editlog-stage
 *     segmentsPerBatch:  8
 *   distcp:
 *     enabled:           true
 *     bandwidthMb:       100
 *     mappers:           50
 *     extraArgs:         []
 * }</pre>
 */
public final class CatchupConfig {

    public enum EditLogSourceKind { STANDBY_NN_DIR, JN_RPC }

    // ── FSImage seeding ──────────────────────────────────────────────────
    public final String        fsImageStagingDir;
    public final List<String>  fsImageIncludePaths;
    public final List<String>  fsImageExcludePaths;
    public final int           fsImageIngestionMappers;

    // ── Edit log replay ──────────────────────────────────────────────────
    public final EditLogSourceKind editLogSource;
    public final String            standbyNameNodeEditsDir;
    public final List<String>      journalNodeRpcAddresses;
    /** layoutVersion;namespaceID;clusterID;cTime — required by JN /getJournal. */
    public final String            jnStorageInfo;
    public final String            editLogStagingDir;
    public final int               segmentsPerBatch;

    // ── DistCp rescue ────────────────────────────────────────────────────
    public final boolean       distcpEnabled;
    public final int           distcpBandwidthMb;
    public final int           distcpMappers;
    public final List<String>  distcpExtraArgs;

    public CatchupConfig(
            String              fsImageStagingDir,
            List<String>        fsImageIncludePaths,
            List<String>        fsImageExcludePaths,
            int                 fsImageIngestionMappers,
            EditLogSourceKind   editLogSource,
            String              standbyNameNodeEditsDir,
            List<String>        journalNodeRpcAddresses,
            String              jnStorageInfo,
            String              editLogStagingDir,
            int                 segmentsPerBatch,
            boolean             distcpEnabled,
            int                 distcpBandwidthMb,
            int                 distcpMappers,
            List<String>        distcpExtraArgs) {
        this.fsImageStagingDir        = fsImageStagingDir;
        this.fsImageIncludePaths      = safeCopy(fsImageIncludePaths);
        this.fsImageExcludePaths      = safeCopy(fsImageExcludePaths);
        this.fsImageIngestionMappers  = fsImageIngestionMappers;
        this.editLogSource            = Objects.requireNonNull(editLogSource);
        this.standbyNameNodeEditsDir  = standbyNameNodeEditsDir;
        this.journalNodeRpcAddresses  = safeCopy(journalNodeRpcAddresses);
        this.jnStorageInfo            = jnStorageInfo;
        this.editLogStagingDir        = editLogStagingDir;
        this.segmentsPerBatch         = segmentsPerBatch;
        this.distcpEnabled            = distcpEnabled;
        this.distcpBandwidthMb        = distcpBandwidthMb;
        this.distcpMappers            = distcpMappers;
        this.distcpExtraArgs          = safeCopy(distcpExtraArgs);
    }

    private static <T> List<T> safeCopy(List<T> list) {
        return list == null ? Collections.emptyList() : List.copyOf(list);
    }

    /** Sensible defaults for operators who haven't customized catchup at all. */
    public static CatchupConfig defaults() {
        return new CatchupConfig(
                "/artio-dr/seed-stage",
                List.of("/warehouse"),
                List.of("/tmp", "/user/hive/warehouse/_temporary"),
                50,
                EditLogSourceKind.STANDBY_NN_DIR,
                null,   // must be set by operator if STANDBY_NN_DIR source is chosen
                Collections.emptyList(),
                null,   // jnStorageInfo — required only for JN_RPC
                "/artio-dr/editlog-stage",
                8,
                true,
                100,
                50,
                Collections.emptyList());
    }
}
