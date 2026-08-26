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
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Exercises {@link FSImageSeedingStrategy} against a {@code file://}-backed
 * staging directory populated with a synthetic oiv-style delimited TSV.
 */
class FSImageSeedingStrategyTest {

    @TempDir Path tmp;

    private InMemoryStateStore stateStore;
    private RecordingEmitter   emitter;
    private CatchupConfig      config;

    @BeforeEach
    void setUp() throws Exception {
        stateStore = new InMemoryStateStore();
        stateStore.start();
        emitter    = new RecordingEmitter();
        config = new CatchupConfig(
                tmp.toUri().toString(),                 // fsImageStagingDir (local)
                List.of("/warehouse"),                  // includePaths
                List.of("/warehouse/_temporary"),       // excludePaths
                10,                                     // ingestionMappers (unused here)
                CatchupConfig.EditLogSourceKind.STANDBY_NN_DIR,
                null, List.of(), null,
                "/artio-dr/editlog-stage", 8,
                false, 100, 50, List.of());
    }

    @Test
    void extractsTxIdFromFsImageFileName() {
        assertThat(FSImageSeedingStrategy.extractTxIdFromFsImageName("fsimage_0000000000012345678"))
                .isEqualTo(12345678L);
        assertThat(FSImageSeedingStrategy.extractTxIdFromFsImageName("fsimage_0000000000012345678.tsv"))
                .isEqualTo(12345678L);
        assertThat(FSImageSeedingStrategy.extractTxIdFromFsImageName("not_an_fsimage")).isNull();
        assertThat(FSImageSeedingStrategy.extractTxIdFromFsImageName(null)).isNull();
    }

    @Test
    void failsClearlyWhenStagingDirHasNoFsImage() throws Exception {
        FSImageSeedingStrategy strategy = new FSImageSeedingStrategy(
                URI.create("file:///"), config, stateStore);

        assertThatThrownBy(() -> strategy.execute(
                stateStore.readWatermarks(), emitter))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No fsimage TSV file matching pattern");
    }

    @Test
    void readsTsvAndEmitsOneCloseEventPerFile() throws Exception {
        Path tsv = tmp.resolve("fsimage_0000000000001234567.tsv");
        // Header + three files + one directory (blocks=0,size=0 skipped) + one
        // excluded path + one outside include prefix.
        Files.writeString(tsv,
                "Path|Replication|ModificationTime|AccessTime|PreferredBlockSize|BlocksCount|FileSize|NSQUOTA|DSQUOTA|Permission|UserName|GroupName\n" +
                "/warehouse/sales.db/orders/dt=2026-04-16|0|2026-04-16 00:00|2026-04-16 00:00|0|0|0|-1|-1|drwxr-xr-x|hive|hive\n" +
                "/warehouse/sales.db/orders/dt=2026-04-16/a.parq|3|2026-04-16 00:00|2026-04-16 00:00|134217728|1|1024|0|0|-rw-r--r--|hive|hive\n" +
                "/warehouse/sales.db/orders/dt=2026-04-16/b.parq|3|2026-04-16 00:00|2026-04-16 00:00|134217728|1|2048|0|0|-rw-r--r--|hive|hive\n" +
                "/warehouse/sales.db/orders/dt=2026-04-16/c.parq|3|2026-04-16 00:00|2026-04-16 00:00|134217728|1|4096|0|0|-rw-r--r--|hive|hive\n" +
                "/warehouse/_temporary/junk.parq|3|2026-04-16 00:00|2026-04-16 00:00|134217728|1|9999|0|0|-rw-r--r--|hive|hive\n" +
                "/user/someone/outside.parq|3|2026-04-16 00:00|2026-04-16 00:00|134217728|1|1111|0|0|-rw-r--r--|hive|hive\n");

        FSImageSeedingStrategy strategy = new FSImageSeedingStrategy(
                URI.create("file:///"), config, stateStore);

        CatchupStrategy.Result result = strategy.execute(
                stateStore.readWatermarks(), emitter);

        assertThat(result.next).isEqualTo(CatchupStrategy.Result.NextPhase.EDIT_LOG_REPLAY);
        assertThat(result.advancedToTxId).isEqualTo(1234567L);

        // Three files emitted total (three data files; dir + excluded + outside filtered).
        // They all share canonical path "sales.orders/dt=2026-04-16" so one emission.
        int totalEvents = emitter.emissions.stream().mapToInt(e -> e.events.size()).sum();
        assertThat(totalEvents).isEqualTo(3);

        // Watermark landed at the fsimage txId
        assertThat(stateStore.readWatermarks().getLastHdfsTxId()).isEqualTo(1234567L);
    }

    @Test
    void picksHighestTxIdWhenMultipleFsImageFiles() throws Exception {
        String header = "Path|Replication|ModificationTime|AccessTime|PreferredBlockSize|BlocksCount|FileSize|NSQUOTA|DSQUOTA|Permission|UserName|GroupName\n";
        String oneFile = "/warehouse/x/a.parq|3|2026-04-16 00:00|2026-04-16 00:00|134217728|1|1024|0|0|-rw-r--r--|hive|hive\n";

        Files.writeString(tmp.resolve("fsimage_0000000000001000000.tsv"), header + oneFile);
        Files.writeString(tmp.resolve("fsimage_0000000000005000000.tsv"), header + oneFile);  // newer
        Files.writeString(tmp.resolve("fsimage_0000000000002000000.tsv"), header + oneFile);

        FSImageSeedingStrategy strategy = new FSImageSeedingStrategy(
                URI.create("file:///"), config, stateStore);

        CatchupStrategy.Result result = strategy.execute(
                stateStore.readWatermarks(), emitter);

        assertThat(result.advancedToTxId).isEqualTo(5_000_000L);
    }

    @Test
    void failsWhenStagingDirectoryDoesNotExist() throws Exception {
        CatchupConfig badConfig = new CatchupConfig(
                "file:///does/not/exist/artio-seed-stage",
                List.of("/warehouse"), List.of(), 10,
                CatchupConfig.EditLogSourceKind.STANDBY_NN_DIR,
                null, List.of(), null,
                "/artio-dr/editlog-stage", 8,
                false, 100, 50, List.of());

        FSImageSeedingStrategy strategy = new FSImageSeedingStrategy(
                URI.create("file:///"), badConfig, stateStore);

        assertThatThrownBy(() -> strategy.execute(
                stateStore.readWatermarks(), emitter))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("FSImage staging directory does not exist");
    }

    // ── Test doubles ───────────────────────────────────────────────────────

    private static final class RecordingEmitter implements CatchupEventEmitter {
        final List<Emission> emissions = new CopyOnWriteArrayList<>();
        @Override public void emit(String canonicalPath, List<CorrelatedEvent> events) {
            emissions.add(new Emission(canonicalPath, List.copyOf(events)));
        }
        record Emission(String canonicalPath, List<CorrelatedEvent> events) {}
    }

    private static final class InMemoryStateStore implements StateStore {
        volatile Watermarks watermarks = Watermarks.uninitialized();
        volatile DaemonPhase phase = DaemonPhase.STARTING;

        @Override public void start() {}
        @Override public Watermarks readWatermarks() { return watermarks; }
        @Override public void writeWatermarks(Watermarks w) { this.watermarks = w; }
        @Override public DaemonPhase readPhase() { return phase; }
        @Override public void writePhase(DaemonPhase p) { this.phase = p; }
        @Override public String readSparkAppId() { return null; }
        @Override public void writeSparkAppId(String id) {}
        @Override public void clearSparkAppId() {}
        @Override public boolean isAcidExcluded(String db, String t) { return false; }
        @Override public void markAcidExcluded(String db, String t) {}
        @Override public int countAcidExcluded() { return 0; }
        @Override public void markInflight(String b, String p, long f, long l) {}
        @Override public void clearInflight(String b) {}
        @Override public Set<String> readInflightBatchIds() { return Set.of(); }
        @Override public void close() {}
    }
}
