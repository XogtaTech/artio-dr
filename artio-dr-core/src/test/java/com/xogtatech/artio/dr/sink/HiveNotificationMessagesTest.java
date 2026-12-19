// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.hms.HmsClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.BatchCreatePartitionRequest;
import software.amazon.awssdk.services.glue.model.BatchCreatePartitionResponse;
import software.amazon.awssdk.services.glue.model.CreateDatabaseRequest;
import software.amazon.awssdk.services.glue.model.CreateTableRequest;
import software.amazon.awssdk.services.glue.model.DeleteDatabaseRequest;
import software.amazon.awssdk.services.glue.model.DeletePartitionRequest;
import software.amazon.awssdk.services.glue.model.DeleteTableRequest;
import software.amazon.awssdk.services.glue.model.UpdatePartitionRequest;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link HiveNotificationMessages} against notification bodies written by
 * Hive 3.1.3's {@code JSONMessageFactory} and Hive 4.1.0's {@code
 * JSONMessageEncoder} and {@code GzipJSONMessageEncoder} (see {@link
 * HiveMessageFixtures}), and both replayers driven end to end by those bodies.
 */
class HiveNotificationMessagesTest {

    static List<String> sources() {
        return HiveMessageFixtures.SOURCES;
    }

    // ── the reader ────────────────────────────────────────────────────────

    @ParameterizedTest
    @MethodSource("sources")
    void readsCreateAndDropDatabase(String source) {
        assertThat(HiveNotificationMessages.createDatabase(HiveMessageFixtures.body(source, "create-database")))
                .isEqualTo(HiveMessageFixtures.database());
        assertThat(HiveNotificationMessages.dropDatabase(HiveMessageFixtures.body(source, "drop-database")))
                .isEqualTo("sales");
    }

    @ParameterizedTest
    @MethodSource("sources")
    void readsTableEvents(String source) {
        assertThat(HiveNotificationMessages.createTable(HiveMessageFixtures.body(source, "create-table")))
                .isEqualTo(HiveMessageFixtures.table());

        var alter = HiveNotificationMessages.alterTable(HiveMessageFixtures.body(source, "alter-table"));
        assertThat(alter.db()).isEqualTo("sales");
        assertThat(alter.table()).isEqualTo("orders");
        assertThat(alter.after()).isEqualTo(HiveMessageFixtures.tableAfter());

        var drop = HiveNotificationMessages.dropTable(HiveMessageFixtures.body(source, "drop-table"));
        assertThat(drop).isEqualTo(new HiveNotificationMessages.TableRef("sales", "orders"));
    }

    @ParameterizedTest
    @MethodSource("sources")
    void readsPartitionEvents(String source) {
        var add = HiveNotificationMessages.addPartition(HiveMessageFixtures.body(source, "add-partition"));
        assertThat(add.db()).isEqualTo("sales");
        assertThat(add.table()).isEqualTo("orders");
        assertThat(add.partitions()).isEqualTo(HiveMessageFixtures.partitions());

        var alter = HiveNotificationMessages.alterPartition(HiveMessageFixtures.body(source, "alter-partition"));
        assertThat(alter.db()).isEqualTo("sales");
        assertThat(alter.table()).isEqualTo("orders");
        assertThat(alter.after()).isEqualTo(HiveMessageFixtures.partitionAfter());

        var drop = HiveNotificationMessages.dropPartition(HiveMessageFixtures.body(source, "drop-partition"));
        assertThat(drop.db()).isEqualTo("sales");
        assertThat(drop.table()).isEqualTo("orders");
        assertThat(drop.partitions()).containsExactly(
                Map.of("dt", "2026-12-19", "region", "eu-west"),
                Map.of("dt", "2026-12-19", "region", "us-east"));
        // Key order is the table's partition-key order, as Hive wrote it.
        for (Map<String, String> spec : drop.partitions()) {
            assertThat(new ArrayList<>(spec.keySet())).containsExactly("dt", "region");
        }
    }

    @Test
    void ignoresFieldsItDoesNotUse() {
        String body = "{\"db\":\"sales\",\"table\":\"orders\",\"futureField\":{\"x\":[1,2]},\"timestamp\":1}";
        assertThat(HiveNotificationMessages.dropTable(body))
                .isEqualTo(new HiveNotificationMessages.TableRef("sales", "orders"));
    }

    @Test
    void refusesBodiesItCannotRead() {
        assertThatThrownBy(() -> HiveNotificationMessages.createTable("not json"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HiveNotificationMessages.createTable("[]"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HiveNotificationMessages.createTable("{\"db\":\"sales\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tableObjJson");
        assertThatThrownBy(() -> HiveNotificationMessages.createTable("{\"tableObjJson\":\"{not thrift\"}"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> HiveNotificationMessages.addPartition("{\"db\":\"sales\"}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("partitionListJson");
        assertThatThrownBy(() -> HiveNotificationMessages.createDatabase(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ── ThriftHmsReplayer, driven by the same bodies ──────────────────────

    @ParameterizedTest
    @MethodSource("sources")
    void thriftReplayerMakesTheMetastoreCalls(String source) throws Exception {
        List<String> calls = new ArrayList<>();
        List<Object> args = new ArrayList<>();
        Table drTable = HiveMessageFixtures.table();
        IMetaStoreClient client = (IMetaStoreClient) Proxy.newProxyInstance(
                IMetaStoreClient.class.getClassLoader(), new Class<?>[]{IMetaStoreClient.class},
                (proxy, m, a) -> {
                    if (m.getName().equals("getTable")) return drTable;
                    calls.add(m.getName());
                    args.add(a == null ? List.of() : List.of(a));
                    return m.getReturnType() == boolean.class ? false
                            : m.getReturnType() == int.class ? 0 : null;
                });
        ThriftHmsReplayer r = new ThriftHmsReplayer("thrift://dr-hms:9083",
                LocationRewrite.prefix(HiveMessageFixtures.PRIMARY, "hdfs://dr-nn:8020"));

        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.CREATE_DATABASE), HiveMessageFixtures.body(source, "create-database"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.CREATE_TABLE), HiveMessageFixtures.body(source, "create-table"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.ALTER_TABLE), HiveMessageFixtures.body(source, "alter-table"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.ADD_PARTITION), HiveMessageFixtures.body(source, "add-partition"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.ALTER_PARTITION), HiveMessageFixtures.body(source, "alter-partition"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.DROP_PARTITION), HiveMessageFixtures.body(source, "drop-partition"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.DROP_TABLE), HiveMessageFixtures.body(source, "drop-table"));
        r.invokeHmsCall(new HmsClient(client), event(HmsEvent.Type.DROP_DATABASE), HiveMessageFixtures.body(source, "drop-database"));

        assertThat(calls).containsExactly("createDatabase", "createTable", "alter_table", "add_partitions",
                "alter_partition", "dropPartition", "dropPartition", "dropTable", "dropDatabase");

        Database db = (Database) args(args, 0).get(0);
        assertThat(db.getLocationUri()).isEqualTo("hdfs://dr-nn:8020/warehouse/sales.db");
        assertThat(db.getDescription()).isEqualTo(HiveMessageFixtures.database().getDescription());

        Table created = (Table) args(args, 1).get(0);
        assertThat(created.getSd().getLocation()).isEqualTo("hdfs://dr-nn:8020/warehouse/sales.db/orders");
        assertThat(created.getPartitionKeys()).extracting(FieldSchema::getName).containsExactly("dt", "region");

        List<Object> alter = args(args, 2);
        assertThat(alter.subList(0, 2)).containsExactly("sales", "orders");
        assertThat(((Table) alter.get(2)).getSd().getLocation())
                .isEqualTo("hdfs://dr-nn:8020/warehouse/sales.db/orders_v2");

        @SuppressWarnings("unchecked")
        List<Partition> added = (List<Partition>) args(args, 3).get(0);
        assertThat(added).extracting(p -> p.getSd().getLocation()).containsExactly(
                "hdfs://dr-nn:8020/warehouse/sales.db/orders/dt=2026-12-19/region=eu-west",
                "hdfs://dr-nn:8020/warehouse/sales.db/orders/dt=2026-12-19/region=us-east");
        assertThat(args(args, 3).subList(1, 3)).containsExactly(true, false);

        assertThat(((Partition) args(args, 4).get(2)).getParameters()).containsEntry("numRows", "42");

        assertThat(args(args, 5)).containsExactly("sales", "orders", List.of("2026-12-19", "eu-west"), false);
        assertThat(args(args, 6)).containsExactly("sales", "orders", List.of("2026-12-19", "us-east"), false);
        assertThat(args(args, 7)).containsExactly("sales", "orders", false, true);
        assertThat(args(args, 8)).containsExactly("sales", false, true, true);
    }

    // ── GlueSdkReplayer, driven by the same bodies ────────────────────────

    @ParameterizedTest
    @MethodSource("sources")
    void glueReplayerMakesTheCatalogCalls(String source) throws Exception {
        List<Object> requests = new ArrayList<>();
        GlueClient glue = (GlueClient) Proxy.newProxyInstance(
                GlueClient.class.getClassLoader(), new Class<?>[]{GlueClient.class},
                (proxy, m, a) -> {
                    if (m.getName().equals("close") || m.getName().equals("serviceName")) return null;
                    requests.add(a[0]);
                    if (m.getName().equals("batchCreatePartition")) {
                        return BatchCreatePartitionResponse.builder().build();
                    }
                    return null;
                });
        GlueSdkReplayer r = new GlueSdkReplayer(glue, "123456789012");

        r.apply(event(HmsEvent.Type.CREATE_DATABASE), HiveMessageFixtures.body(source, "create-database"));
        r.apply(event(HmsEvent.Type.CREATE_TABLE), HiveMessageFixtures.body(source, "create-table"));
        r.apply(event(HmsEvent.Type.ALTER_TABLE), HiveMessageFixtures.body(source, "alter-table"));
        r.apply(event(HmsEvent.Type.ADD_PARTITION), HiveMessageFixtures.body(source, "add-partition"));
        r.apply(event(HmsEvent.Type.ALTER_PARTITION), HiveMessageFixtures.body(source, "alter-partition"));
        r.apply(event(HmsEvent.Type.DROP_PARTITION), HiveMessageFixtures.body(source, "drop-partition"));
        r.apply(event(HmsEvent.Type.DROP_TABLE), HiveMessageFixtures.body(source, "drop-table"));
        r.apply(event(HmsEvent.Type.DROP_DATABASE), HiveMessageFixtures.body(source, "drop-database"));

        assertThat(requests).hasSize(9);
        var cdb = (CreateDatabaseRequest) requests.get(0);
        assertThat(cdb.catalogId()).isEqualTo("123456789012");
        assertThat(cdb.databaseInput().name()).isEqualTo("sales");
        assertThat(cdb.databaseInput().parameters()).containsEntry("tab\tnewline\n", "\u0001ctrl");

        var ct = (CreateTableRequest) requests.get(1);
        assertThat(ct.databaseName()).isEqualTo("sales");
        assertThat(ct.tableInput().name()).isEqualTo("orders");
        assertThat(ct.tableInput().storageDescriptor().columns()).hasSize(4);
        assertThat(ct.tableInput().partitionKeys()).extracting(c -> c.name()).containsExactly("dt", "region");

        var ut = (UpdateTableRequest) requests.get(2);
        assertThat(ut.tableInput().storageDescriptor().columns()).hasSize(5);

        var bp = (BatchCreatePartitionRequest) requests.get(3);
        assertThat(bp.tableName()).isEqualTo("orders");
        assertThat(bp.partitionInputList()).extracting(p -> p.values()).containsExactly(
                List.of("2026-12-19", "eu-west"), List.of("2026-12-19", "us-east"));

        var up = (UpdatePartitionRequest) requests.get(4);
        assertThat(up.partitionValueList()).containsExactly("2026-12-19", "eu-west");
        assertThat(up.partitionInput().parameters()).containsEntry("numRows", "42");

        assertThat(((DeletePartitionRequest) requests.get(5)).partitionValues()).containsExactly("2026-12-19", "eu-west");
        assertThat(((DeletePartitionRequest) requests.get(6)).partitionValues()).containsExactly("2026-12-19", "us-east");
        var dt = (DeleteTableRequest) requests.get(7);
        assertThat(dt.databaseName()).isEqualTo("sales");
        assertThat(dt.name()).isEqualTo("orders");
        assertThat(((DeleteDatabaseRequest) requests.get(8)).name()).isEqualTo("sales");
    }

    private static HmsEvent event(HmsEvent.Type type) {
        return new HmsEvent(1L, type, "sales", "orders", null, null, Instant.EPOCH);
    }

    @SuppressWarnings("unchecked")
    private static List<Object> args(List<Object> all, int i) {
        return (List<Object>) all.get(i);
    }
}
