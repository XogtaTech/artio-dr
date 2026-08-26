/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.stream;

import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

class EventCorrelatorTest {

    private final List<CorrelatedEvent> emitted = new CopyOnWriteArrayList<>();
    private EventCorrelator correlator;

    @AfterEach
    void tearDown() throws Exception {
        if (correlator != null) correlator.stop();
    }

    // ── Correlation key derivation ─────────────────────────────────────────

    @Test
    void derivesTableLevelKeyFromFilePath() {
        HdfsEvent e = closeEvent(100, "/warehouse/sales.db/orders/part=2026-01-01/f.parquet");
        assertThat(EventCorrelator.keyForHdfs(e)).isEqualTo("sales.orders/part=2026-01-01");
    }

    @Test
    void derivesTableLevelKeyFromMultiLevelPartition() {
        HdfsEvent e = closeEvent(101,
                "/warehouse/sales.db/orders/region=US/dt=2026-01-01/part-00001.parquet");
        assertThat(EventCorrelator.keyForHdfs(e))
                .isEqualTo("sales.orders/region=US/dt=2026-01-01");
    }

    @Test
    void derivesTableOnlyKeyForNonPartitionedTable() {
        HdfsEvent e = closeEvent(102, "/warehouse/sales.db/customers/data.parquet");
        assertThat(EventCorrelator.keyForHdfs(e)).isEqualTo("sales.customers");
    }

    @Test
    void returnsNullForNonWarehousePath() {
        HdfsEvent e = closeEvent(103, "/tmp/staging/file.txt");
        assertThat(EventCorrelator.keyForHdfs(e)).isNull();
    }

    // ── Correlation behaviour ──────────────────────────────────────────────

    @Test
    void pairsHdfsAndHmsEventsOnSameKey() {
        correlator = new EventCorrelator(5000, emitted::add);
        correlator.start();

        HdfsEvent hdfs = closeEvent(200, "/warehouse/sales.db/orders/part=2026-01-01/f.parquet");
        HmsEvent  hms  = addPartition(300, "sales", "orders", "part=2026-01-01");

        correlator.acceptHdfs(hdfs);
        correlator.acceptHms(hms);

        assertThat(emitted).hasSize(1);
        assertThat(emitted.get(0).getForm()).isEqualTo(CorrelatedEvent.Form.CORRELATED);
        assertThat(emitted.get(0).getHdfsEvent()).isEqualTo(hdfs);
        assertThat(emitted.get(0).getHmsEvent()).isEqualTo(hms);
    }

    @Test
    void pairsWhenHmsArrivesFirst() {
        correlator = new EventCorrelator(5000, emitted::add);
        correlator.start();

        HmsEvent  hms  = addPartition(400, "db", "t", "dt=X");
        HdfsEvent hdfs = closeEvent(401, "/warehouse/db.db/t/dt=X/f.parquet");

        correlator.acceptHms(hms);
        correlator.acceptHdfs(hdfs);

        assertThat(emitted).hasSize(1);
        assertThat(emitted.get(0).getForm()).isEqualTo(CorrelatedEvent.Form.CORRELATED);
    }

    @Test
    void emitsHdfsOnlyAfterCorrelationWindow() throws Exception {
        correlator = new EventCorrelator(500, emitted::add);  // 500ms window
        correlator.start();

        correlator.acceptHdfs(closeEvent(500, "/warehouse/db.db/t/dt=A/f.parquet"));
        // No HMS partner arrives
        Thread.sleep(2000);

        assertThat(emitted).hasSize(1);
        assertThat(emitted.get(0).getForm()).isEqualTo(CorrelatedEvent.Form.HDFS_ONLY);
    }

    @Test
    void emitsHmsOnlyAfterCorrelationWindow() throws Exception {
        correlator = new EventCorrelator(500, emitted::add);
        correlator.start();

        correlator.acceptHms(addPartition(600, "db", "t", "dt=B"));
        Thread.sleep(2000);

        assertThat(emitted).hasSize(1);
        assertThat(emitted.get(0).getForm()).isEqualTo(CorrelatedEvent.Form.HMS_ONLY);
    }

    @Test
    void databaseLevelHmsEventsEmitImmediatelyAsHmsOnly() {
        correlator = new EventCorrelator(5000, emitted::add);
        correlator.start();

        HmsEvent dbCreate = new HmsEvent(700, HmsEvent.Type.CREATE_DATABASE,
                "newdb", null, null, "{}", Instant.now());
        correlator.acceptHms(dbCreate);

        assertThat(emitted).hasSize(1);
        assertThat(emitted.get(0).getForm()).isEqualTo(CorrelatedEvent.Form.HMS_ONLY);
    }

    @Test
    void appendEventsPassThroughUncorrelated() {
        correlator = new EventCorrelator(5000, emitted::add);
        correlator.start();

        HdfsEvent append = new HdfsEvent(800, HdfsEvent.Type.APPEND,
                "/warehouse/db.db/t/f.parquet", null, -1, List.of(), Instant.now());
        correlator.acceptHdfs(append);

        // APPEND is not replicable — pass through immediately as HDFS_ONLY
        assertThat(emitted).hasSize(1);
        assertThat(emitted.get(0).getForm()).isEqualTo(CorrelatedEvent.Form.HDFS_ONLY);
        assertThat(emitted.get(0).getHdfsEvent().getType()).isEqualTo(HdfsEvent.Type.APPEND);
    }

    @Test
    void stopFlushesPendingEventsDownstream() throws Exception {
        correlator = new EventCorrelator(60_000, emitted::add);  // long window
        correlator.start();

        correlator.acceptHdfs(closeEvent(900, "/warehouse/db.db/t/dt=Z/f.parquet"));
        correlator.acceptHms(addPartition(901, "other", "t2", "x=y"));

        // Pending events; no timeouts yet
        assertThat(emitted).isEmpty();

        correlator.stop();

        // On stop, both pending events should be flushed as unpaired
        assertThat(emitted).hasSize(2);
        assertThat(emitted).extracting(CorrelatedEvent::getForm)
                .containsExactlyInAnyOrder(
                        CorrelatedEvent.Form.HDFS_ONLY,
                        CorrelatedEvent.Form.HMS_ONLY);
    }

    // ── Regression: same-key collision must not drop events ────────────────

    /**
     * Regression: two CLOSE events for DIFFERENT files in the SAME partition
     * derive the same correlation key. The old single-event map silently
     * replaced the first pending event — permanent data loss. The list-based
     * map must queue both and emit both.
     */
    @Test
    void sameKeyHdfsEventsQueueInsteadOfReplacing() throws Exception {
        correlator = new EventCorrelator(500, emitted::add);  // short window
        correlator.start();

        correlator.acceptHdfs(closeEvent(1000, "/warehouse/db.db/t/dt=A/f1.parquet"));
        correlator.acceptHdfs(closeEvent(1001, "/warehouse/db.db/t/dt=A/f2.parquet"));
        // No HMS partner arrives — both must time out and be emitted
        Thread.sleep(2000);

        assertThat(emitted).hasSize(2);
        assertThat(emitted).extracting(CorrelatedEvent::getForm)
                .containsOnly(CorrelatedEvent.Form.HDFS_ONLY);
        assertThat(emitted).extracting(e -> e.getHdfsEvent().getPath())
                .containsExactlyInAnyOrder(
                        "/warehouse/db.db/t/dt=A/f1.parquet",
                        "/warehouse/db.db/t/dt=A/f2.parquet");
    }

    /** Same collision scenario on the HMS side. */
    @Test
    void sameKeyHmsEventsQueueInsteadOfReplacing() throws Exception {
        correlator = new EventCorrelator(500, emitted::add);
        correlator.start();

        correlator.acceptHms(addPartition(2000, "db", "t", "dt=A"));
        correlator.acceptHms(addPartition(2001, "db", "t", "dt=A"));
        Thread.sleep(2000);

        assertThat(emitted).hasSize(2);
        assertThat(emitted).extracting(CorrelatedEvent::getForm)
                .containsOnly(CorrelatedEvent.Form.HMS_ONLY);
        assertThat(emitted).extracting(e -> e.getHmsEvent().getEventId())
                .containsExactlyInAnyOrder(2000L, 2001L);
    }

    /** Multiple queued HDFS events pair FIFO with multiple HMS partners. */
    @Test
    void queuedSameKeyEventsPairInFifoOrder() {
        correlator = new EventCorrelator(60_000, emitted::add);
        correlator.start();

        HdfsEvent first  = closeEvent(3000, "/warehouse/db.db/t/dt=A/f1.parquet");
        HdfsEvent second = closeEvent(3001, "/warehouse/db.db/t/dt=A/f2.parquet");
        HmsEvent  hms1   = addPartition(3002, "db", "t", "dt=A");
        HmsEvent  hms2   = addPartition(3003, "db", "t", "dt=A");

        correlator.acceptHdfs(first);
        correlator.acceptHdfs(second);
        correlator.acceptHms(hms1);
        correlator.acceptHms(hms2);

        assertThat(emitted).hasSize(2);
        assertThat(emitted).extracting(CorrelatedEvent::getForm)
                .containsOnly(CorrelatedEvent.Form.CORRELATED);
        // FIFO: oldest HDFS pairs with first-arriving HMS
        assertThat(emitted.get(0).getHdfsEvent()).isEqualTo(first);
        assertThat(emitted.get(0).getHmsEvent()).isEqualTo(hms1);
        assertThat(emitted.get(1).getHdfsEvent()).isEqualTo(second);
        assertThat(emitted.get(1).getHmsEvent()).isEqualTo(hms2);
    }

    // ── Factories ──────────────────────────────────────────────────────────

    private static HdfsEvent closeEvent(long txId, String path) {
        return new HdfsEvent(txId, HdfsEvent.Type.CLOSE, path, null,
                1024, List.of("dn-01"), Instant.now());
    }

    private static HmsEvent addPartition(long eventId, String db, String table, String partSpec) {
        return new HmsEvent(eventId, HmsEvent.Type.ADD_PARTITION,
                db, table, partSpec, "{}", Instant.now());
    }
}
