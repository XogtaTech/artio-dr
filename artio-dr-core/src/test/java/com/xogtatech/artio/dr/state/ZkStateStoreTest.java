// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.state;

import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.Watermarks;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for {@link ZkStateStore} against a real in-process ZooKeeper
 * via {@code curator-test}. No mocking — the whole point of the state store is
 * its interaction with ZK semantics, so we test that for real.
 */
class ZkStateStoreTest {

    private ZkTestEnsemble      zk;
    private CuratorFramework   curator;
    private ZkStateStore       store;

    @BeforeEach
    void setUp() throws Exception {
        zk = new ZkTestEnsemble();
        curator = CuratorFrameworkFactory.builder()
                .connectString(zk.getConnectString())
                .namespace(zk.namespace())
                .retryPolicy(new RetryOneTime(100))
                .build();
        curator.start();
        curator.blockUntilConnected();
        store = new ZkStateStore(curator);
        store.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (curator != null) curator.close();
        if (zk != null) zk.close();
    }

    @Test
    void readsUninitializedWatermarksWhenAbsent() throws Exception {
        Watermarks w = store.readWatermarks();
        assertThat(w.isInitialized()).isFalse();
        assertThat(w.getLastHdfsTxId()).isEqualTo(Watermarks.UNINITIALIZED);
        assertThat(w.getLastHmsEventId()).isEqualTo(Watermarks.UNINITIALIZED);
    }

    @Test
    void roundTripsWatermarksThroughZk() throws Exception {
        Watermarks original = Watermarks.uninitialized()
                .withHdfsTxId(12345L)
                .withHmsEventId(678L);
        store.writeWatermarks(original);

        Watermarks read = store.readWatermarks();
        assertThat(read.getLastHdfsTxId()).isEqualTo(12345L);
        assertThat(read.getLastHmsEventId()).isEqualTo(678L);
        assertThat(read.isInitialized()).isTrue();
    }

    /**
     * Stored watermarks are decoded strictly: a record missing a position (which
     * would read as zero and move the resume point), carrying a key this release
     * does not define, or followed by trailing data is refused, not repaired.
     */
    @Test
    void watermarksInAnyOtherShapeAreRefused() throws Exception {
        String[] shapes = {
            "{\"lastHmsEventId\":7,\"updatedAt\":\"2026-12-01T12:00:00Z\"}",
            "{\"lastHdfsTxId\":5,\"lastHmsEventId\":7}",
            "{\"lastHdfsTxId\":null,\"lastHmsEventId\":7,\"updatedAt\":\"2026-12-01T12:00:00Z\"}",
            "{\"lastHdfsTxId\":5,\"lastHmsEventId\":7,\"updatedAt\":\"2026-12-01T12:00:00Z\",\"hdfsTxId\":9}",
            "{\"lastHdfsTxId\":5,\"lastHmsEventId\":7,\"updatedAt\":\"2026-12-01T12:00:00Z\"} {}",
        };
        for (String shape : shapes) {
            curator.create().orSetData().creatingParentsIfNeeded()
                    .forPath(ZkPaths.WATERMARKS, shape.getBytes(StandardCharsets.UTF_8));
            assertThatThrownBy(store::readWatermarks).as(shape)
                    .isInstanceOf(com.fasterxml.jackson.core.JacksonException.class);
            assertThatThrownBy(() -> store.advanceHdfsTxId(100L)).as(shape)
                    .isInstanceOf(com.fasterxml.jackson.core.JacksonException.class);
        }
        curator.setData().forPath(ZkPaths.WATERMARKS,
                "{\"lastHdfsTxId\":5,\"lastHmsEventId\":7,\"updatedAt\":\"2026-12-01T12:00:00Z\"}"
                        .getBytes(StandardCharsets.UTF_8));
        assertThat(store.readWatermarks().getLastHdfsTxId()).isEqualTo(5L);
    }

    // ── Regression: concurrent watermark advancement must not lose updates ──

    /**
     * Regression: the HDFS poller and HMS poller both checkpoint through this
     * store. The old read-then-write pattern raced: two threads could both
     * read the same watermarks and each write back only its own stream's
     * advance, silently reverting the other's. The atomic advance methods
     * plus the internal lock must preserve BOTH streams' progress.
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.MINUTES) // a hang guard only; nothing below waits on the clock
    void concurrentAdvancesDoNotLoseUpdates() throws Exception {
        store.writeWatermarks(Watermarks.uninitialized());
        int iterations = 200;
        runTogether(
                () -> { for (long i = 1; i <= iterations; i++) store.advanceHdfsTxId(i); return null; },
                () -> { for (long i = 1; i <= iterations; i++) store.advanceHmsEventId(i); return null; });

        Watermarks final_ = store.readWatermarks();
        assertThat(final_.getLastHdfsTxId())
                .as("HDFS watermark must reach %d despite concurrent HMS advances", iterations)
                .isEqualTo(iterations);
        assertThat(final_.getLastHmsEventId())
                .as("HMS watermark must reach %d despite concurrent HDFS advances", iterations)
                .isEqualTo(iterations);
    }

    /**
     * The case the in-process monitor cannot cover: two stores — two daemons,
     * each with its own ZooKeeper session — advancing the same record. Each
     * advance must be a compare-and-set on the znode's version, or one store's
     * write of a stale read silently reverts the other's stream.
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.MINUTES) // a hang guard only
    void advancesFromTwoStoresDoNotLoseUpdates() throws Exception {
        store.writeWatermarks(Watermarks.uninitialized());
        try (CuratorFramework other = CuratorFrameworkFactory.builder()
                .connectString(zk.getConnectString())
                .namespace(zk.namespace())
                .retryPolicy(new RetryOneTime(100))
                .build()) {
            other.start();
            other.blockUntilConnected();
            ZkStateStore second = new ZkStateStore(other);
            int iterations = 200;
            // Each store advances one stream only, so a value one store's
            // stale write reverts is never written again by anyone.
            runTogether(
                    () -> { for (long i = 1; i <= iterations; i++) store.advanceHdfsTxId(i); return null; },
                    () -> { for (long i = 1; i <= iterations; i++) second.advanceHmsEventId(i); return null; });
            for (Watermarks w : List.of(store.readWatermarks(), second.readWatermarks())) {
                assertThat(w.getLastHdfsTxId()).as("HDFS watermark across two stores").isEqualTo(iterations);
                assertThat(w.getLastHmsEventId()).as("HMS watermark across two stores").isEqualTo(iterations);
            }
        }
    }

    /**
     * Runs every task at once — all released by one latch — and waits for each
     * to finish, rethrowing the first failure. Completion is what is awaited,
     * never a wall-clock budget, so a slow host makes this slower, not wrong.
     */
    @SafeVarargs
    private static void runTogether(Callable<Void>... tasks) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(tasks.length);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Void>> running = new ArrayList<>();
            for (Callable<Void> task : tasks) {
                running.add(pool.submit(() -> { start.await(); return task.call(); }));
            }
            start.countDown();
            for (Future<Void> f : running) {
                try {
                    f.get();
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof Exception cause) throw cause;
                    throw e;
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /** Watermark advances are monotonic — a stale/lower value must be ignored. */
    @Test
    void advancesAreMonotonic() throws Exception {
        store.writeWatermarks(Watermarks.uninitialized());
        store.advanceHdfsTxId(100);
        store.advanceHdfsTxId(50);    // stale — must not regress
        store.advanceHmsEventId(200);
        store.advanceHmsEventId(150); // stale — must not regress

        Watermarks w = store.readWatermarks();
        assertThat(w.getLastHdfsTxId()).isEqualTo(100);
        assertThat(w.getLastHmsEventId()).isEqualTo(200);
    }

    @Test
    void phaseDefaultsToStartingWhenAbsent() throws Exception {
        assertThat(store.readPhase()).isEqualTo(DaemonPhase.STARTING);
    }

    @Test
    void phaseTransitionsAreDurable() throws Exception {
        store.writePhase(DaemonPhase.SEEDING);
        assertThat(store.readPhase()).isEqualTo(DaemonPhase.SEEDING);

        store.writePhase(DaemonPhase.LIVE);
        assertThat(store.readPhase()).isEqualTo(DaemonPhase.LIVE);
    }

    @Test
    void sparkAppIdLifecycle() throws Exception {
        assertThat(store.readSparkAppId()).isNull();

        store.writeSparkAppId("application_1700000000000_0042");
        assertThat(store.readSparkAppId()).isEqualTo("application_1700000000000_0042");

        store.clearSparkAppId();
        assertThat(store.readSparkAppId()).isNull();

        // idempotent clear
        store.clearSparkAppId();
    }

    @Test
    void acidExclusionsAreIdempotentAndCountable() throws Exception {
        assertThat(store.countAcidExcluded()).isZero();
        assertThat(store.isAcidExcluded("db1", "legacy_acid")).isFalse();

        store.markAcidExcluded("db1", "legacy_acid");
        assertThat(store.isAcidExcluded("db1", "legacy_acid")).isTrue();
        assertThat(store.countAcidExcluded()).isEqualTo(1);

        // Idempotent — marking again should not raise or inflate count
        store.markAcidExcluded("db1", "legacy_acid");
        assertThat(store.countAcidExcluded()).isEqualTo(1);

        store.markAcidExcluded("db1", "another_acid");
        store.markAcidExcluded("db2", "yet_another");
        assertThat(store.countAcidExcluded()).isEqualTo(3);
    }

    @Test
    void stateSurvivesFreshStoreInstance() throws Exception {
        store.writeWatermarks(Watermarks.uninitialized()
                .withHdfsTxId(9999L).withHmsEventId(111L));
        store.writePhase(DaemonPhase.LIVE);
        store.markAcidExcluded("db", "t");

        // Simulate daemon restart: new store on same Curator+ZK namespace
        ZkStateStore fresh = new ZkStateStore(curator);
        fresh.start();

        assertThat(fresh.readWatermarks().getLastHdfsTxId()).isEqualTo(9999L);
        assertThat(fresh.readPhase()).isEqualTo(DaemonPhase.LIVE);
        assertThat(fresh.isAcidExcluded("db", "t")).isTrue();
    }
}
