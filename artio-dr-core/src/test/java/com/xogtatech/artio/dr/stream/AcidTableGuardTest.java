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
import com.xogtatech.artio.dr.common.JsonMapper;
import com.xogtatech.artio.dr.daemon.DaemonConfig;
import com.xogtatech.artio.dr.state.StateStore;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TJSONProtocol;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AcidTableGuardTest {

    private final List<HmsEvent>  hmsPassed  = new ArrayList<>();
    private final List<HdfsEvent> hdfsPassed = new ArrayList<>();
    private final List<String>    skips      = new ArrayList<>();

    /** A notification body as Hive 3 writes it: the table as TJSON inside a JSON string. */
    private static String body(String field, String db, String name, boolean transactional) throws Exception {
        Table t = new Table();
        t.setDbName(db);
        t.setTableName(name);
        StorageDescriptor sd = new StorageDescriptor();
        sd.setLocation("hdfs://primary-nn:8020/warehouse/" + db + ".db/" + name);
        t.setSd(sd);
        Map<String, String> params = new HashMap<>();
        if (transactional) {
            params.put("transactional", "true");
            params.put("transactional_properties", "insert_only");
        }
        t.setParameters(params);
        String tjson = new TSerializer(new TJSONProtocol.Factory()).toString(t, "UTF-8");
        return JsonMapper.instance().writeValueAsString(Map.of(field, tjson));
    }

    private static HmsEvent hms(long id, HmsEvent.Type type, String db, String table, String body) {
        return new HmsEvent(id, type, db, table, null, body, Instant.now());
    }

    private static HdfsEvent close(long txId, String path) {
        return new HdfsEvent(txId, HdfsEvent.Type.CLOSE, path, null, 1L, List.of(), Instant.now());
    }

    @Test
    void withholdsAcidTablesFromBothStreamsAndRecordsThem() throws Exception {
        StateStore store = mock(StateStore.class);
        AcidTableGuard guard = new AcidTableGuard(store, DaemonConfig.AcidAction.SKIP_AND_ALERT, skips::add);
        var hmsSink  = guard.hms(hmsPassed::add);
        var hdfsSink = guard.hdfs(hdfsPassed::add);

        hmsSink.accept(hms(1, HmsEvent.Type.CREATE_TABLE, "sales", "orders",
                body("tableObjJson", "sales", "orders", true)));
        hmsSink.accept(hms(2, HmsEvent.Type.CREATE_TABLE, "sales", "customers",
                body("tableObjJson", "sales", "customers", false)));
        // Converted by ALTER: that event and everything after it is withheld.
        hmsSink.accept(hms(3, HmsEvent.Type.ALTER_TABLE, "sales", "customers",
                body("tableObjAfterJson", "sales", "customers", true)));
        hmsSink.accept(hms(4, HmsEvent.Type.ADD_PARTITION, "sales", "customers", "{}"));

        assertThat(hmsPassed).extracting(HmsEvent::getEventId).containsExactly(2L);
        verify(store).markAcidExcluded("sales", "orders");
        verify(store).markAcidExcluded("sales", "customers");

        hdfsSink.accept(close(10, "/warehouse/sales.db/orders/000000_0"));
        hdfsSink.accept(close(11, "/warehouse/sales.db/customers/dt=1/000000_0"));
        hdfsSink.accept(close(12, "/warehouse/other.db/t/delta_0000001_0000001_0000/bucket_00000"));
        hdfsSink.accept(close(13, "/warehouse/sales.db/plain/part-0.parquet"));
        assertThat(hdfsPassed).extracting(HdfsEvent::getTxId).containsExactly(13L);

        assertThat(guard.metadataEventsSkipped()).isEqualTo(3);
        assertThat(guard.filesSkipped()).isEqualTo(3);
        assertThat(skips).containsExactly("metadata", "metadata", "metadata", "files", "files", "files");
    }

    @Test
    void anExclusionRecordedEarlierStillApplies() throws Exception {
        StateStore store = mock(StateStore.class);
        when(store.isAcidExcluded("sales", "orders")).thenReturn(true);
        AcidTableGuard guard = new AcidTableGuard(store, DaemonConfig.AcidAction.SKIP_AND_ALERT, null);
        guard.hms(hmsPassed::add).accept(hms(1, HmsEvent.Type.ADD_PARTITION, "sales", "orders", "{}"));
        assertThat(hmsPassed).isEmpty();
        verify(store, never()).markAcidExcluded(anyString(), anyString());
    }

    @Test
    void databaseEventsAndUnreadableBodiesPassThrough() {
        AcidTableGuard guard = new AcidTableGuard(null, DaemonConfig.AcidAction.SKIP_AND_ALERT, null);
        var sink = guard.hms(hmsPassed::add);
        sink.accept(hms(1, HmsEvent.Type.CREATE_DATABASE, "sales", null, "{\"db\":\"sales\"}"));
        sink.accept(hms(2, HmsEvent.Type.CREATE_TABLE, "sales", "t", "H4sIAAAA-not-json"));
        assertThat(hmsPassed).hasSize(2);
    }

    @Test
    void acidDirectoriesAreRecognisedWithoutMetadata() {
        AcidTableGuard guard = new AcidTableGuard(null, DaemonConfig.AcidAction.SKIP_AND_ALERT, null);
        assertThat(guard.excludesPath("/w/db/t/base_0000005/bucket_00000")).isTrue();
        assertThat(guard.excludesPath("/w/db/t/base_0000005_v0000012/bucket_00000")).isTrue();
        assertThat(guard.excludesPath("hdfs://nn:8020/w/db/t/dt=1/delete_delta_0000003_0000003_0000/b")).isTrue();
        assertThat(guard.excludesPath("/w/db/t/part-0.parquet")).isFalse();
        assertThat(guard.excludesPath("/w/db/t/_delta_log/0.json")).isFalse();
        assertThat(guard.excludesPath("/w/db/t/delta_x_1/f")).isFalse();
    }

    @Test
    void catchupOutputLosesOnlyAcidFiles() {
        AcidTableGuard guard = new AcidTableGuard(null, DaemonConfig.AcidAction.SKIP_AND_ALERT, null);
        List<CorrelatedEvent> kept = guard.filterCatchup(List.of(
                CorrelatedEvent.hdfsOnly(close(1, "/w/db/t/delta_0000001_0000001/bucket_0")),
                CorrelatedEvent.hdfsOnly(close(2, "/w/db/t2/part-0.parquet"))));
        assertThat(kept).extracting(e -> e.getHdfsEvent().getTxId()).containsExactly(2L);
    }

    @Test
    void theTableIsRecordedOnlyOncePerEvent() throws Exception {
        StateStore store = mock(StateStore.class);
        AcidTableGuard guard = new AcidTableGuard(store, DaemonConfig.AcidAction.SKIP_AND_ALERT, null);
        guard.hms(hmsPassed::add).accept(hms(1, HmsEvent.Type.CREATE_TABLE, "Sales", "Orders",
                body("tableObjJson", "Sales", "Orders", true)));
        verify(store, times(1)).markAcidExcluded("Sales", "Orders");
    }
}
