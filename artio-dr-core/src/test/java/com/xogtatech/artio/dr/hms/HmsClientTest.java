// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.hms;

import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.AddPartitionsResult;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.GetTableResult;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.NotificationEventRequest;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.objenesis.ObjenesisStd;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Every call {@link HmsClient} offers reaches the metastore as an RPC that a
 * Hive 3.1.3 metastore serves ({@code hive-3.1.3-thrift-rpcs.txt}). Hive 4
 * serves them too: they are methods of the Hive 4 {@code
 * ThriftHiveMetastore.Iface} this compiles against.
 *
 * <p>The client is built without connecting and given a recording Thrift
 * stub in place of the connection Hive's constructor would open, so the
 * RPCs recorded are exactly what would go on the wire.
 */
class HmsClientTest {

    private final List<String> rpcs = new ArrayList<>();
    private final List<Object[]> args = new ArrayList<>();
    private final Map<String, Object> answers = new LinkedHashMap<>();
    private HmsClient hms;

    @BeforeEach
    void connectToARecordingStub() throws Exception {
        ThriftHiveMetastore.Iface stub = (ThriftHiveMetastore.Iface) Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {ThriftHiveMetastore.Iface.class},
                (proxy, m, a) -> {
                    rpcs.add(m.getName());
                    args.add(a == null ? new Object[0] : a);
                    Object answer = answers.get(m.getName());
                    if (answer instanceof Exception e) throw e;
                    if (answer != null) return answer;
                    Class<?> r = m.getReturnType();
                    return r == boolean.class ? Boolean.TRUE : r == List.class ? List.of() : null;
                });
        HmsMetaStoreClient msc = new ObjenesisStd().newInstance(HmsMetaStoreClient.class);
        Field client = HiveMetaStoreClient.class.getDeclaredField("client");
        client.setAccessible(true);
        client.set(msc, stub);
        hms = new HmsClient(msc);
    }

    @Test
    void everyCallIsAnRpcHive31Serves() throws Exception {
        Table t = new Table();
        t.setDbName("sales");
        t.setTableName("orders");
        Partition p = new Partition();
        p.setDbName("sales");
        p.setTableName("orders");
        p.setValues(List.of("2026-12-19"));
        answers.put("get_table_req", new GetTableResult(t));
        answers.put("add_partitions_req", new AddPartitionsResult());

        Map<String, Call> calls = new LinkedHashMap<>();
        calls.put("createDatabase", () -> hms.createDatabase(new Database("sales", null, "hdfs:/w/sales.db", Map.of())));
        calls.put("getDatabase", () -> hms.getDatabase("sales"));
        calls.put("getAllDatabases", () -> hms.getAllDatabases());
        calls.put("dropDatabase", () -> hms.dropDatabase("sales", false, true, true));
        calls.put("createTable", () -> hms.createTable(t));
        calls.put("getTable", () -> assertThat(hms.getTable("sales", "orders")).isSameAs(t));
        calls.put("getAllTables", () -> hms.getAllTables("sales"));
        calls.put("alterTable", () -> hms.alterTable("sales", "orders", t));
        calls.put("dropTable", () -> hms.dropTable("sales", "orders", false, true));
        calls.put("addPartitions", () -> hms.addPartitions(List.of(p), true));
        calls.put("alterPartition", () -> hms.alterPartition("sales", "orders", p));
        calls.put("dropPartition", () -> hms.dropPartition("sales", "orders", List.of("2026-12-19"), false));
        calls.put("getPartition", () -> hms.getPartition("sales", "orders", List.of("2026-12-19")));
        calls.put("listPartitions", () -> hms.listPartitions("sales", "orders", (short) -1));
        calls.put("listPartitionNames", () -> hms.listPartitionNames("sales", "orders", (short) -1));
        calls.put("getPartitionsByNames", () -> hms.getPartitionsByNames("sales", "orders", List.of("dt=2026-12-19")));
        calls.put("getNextNotification", () -> hms.getNextNotification(41L, 500));
        calls.put("getCurrentNotificationEventId", () -> hms.getCurrentNotificationEventId());
        calls.put("close", () -> hms.close());

        // Every public method of the facade is exercised here.
        Set<String> facade = Arrays.stream(HmsClient.class.getDeclaredMethods())
                .filter(m -> Modifier.isPublic(m.getModifiers()) && !Modifier.isStatic(m.getModifiers()))
                .map(Method::getName).collect(Collectors.toCollection(TreeSet::new));
        assertThat(new TreeSet<>(calls.keySet())).isEqualTo(facade);

        Set<String> hive31 = hive31Rpcs();
        for (Map.Entry<String, Call> c : calls.entrySet()) {
            int before = rpcs.size();
            c.getValue().run();
            List<String> sent = rpcs.subList(before, rpcs.size());
            assertThat(sent).as("%s reaches the metastore", c.getKey()).isNotEmpty();
            assertThat(hive31).as("RPCs %s sends", c.getKey()).containsAll(sent);
        }
        assertThat(rpcs).containsExactly(
                "create_database", "get_database", "get_all_databases", "drop_database",
                "create_table", "get_table_req", "get_all_tables",
                "alter_table_with_environment_context", "drop_table_with_environment_context",
                "add_partitions_req", "alter_partition_with_environment_context",
                "drop_partition_with_environment_context", "get_partition", "get_partitions",
                "get_partition_names", "get_partitions_by_names", "get_next_notification",
                "get_current_notificationEventId", "shutdown");
    }

    @Test
    void retryingMetaStoreClientCanProxyIt() {
        // RetryingMetaStoreClient proxies getInterfaces() of the class it is
        // given, not its superclasses' interfaces.
        assertThat(HmsMetaStoreClient.class.getInterfaces())
                .contains(org.apache.hadoop.hive.metastore.IMetaStoreClient.class);
    }

    @Test
    void addPartitionsIsIdempotentWhenAsked() throws Exception {
        answers.put("add_partitions_req", new AddPartitionsResult());
        Partition p = new Partition();
        p.setDbName("sales");
        p.setTableName("orders");
        hms.addPartitions(List.of(p), true);
        var req = (org.apache.hadoop.hive.metastore.api.AddPartitionsRequest) args.get(0)[0];
        assertThat(req.isIfNotExists()).isTrue();
        assertThat(req.isNeedResult()).isFalse();
        assertThat(req.getDbName()).isEqualTo("sales");
        assertThat(req.getTblName()).isEqualTo("orders");
    }

    @Test
    void dropsOfAbsentObjectsAreIgnoredOnlyWhenAsked() throws Exception {
        answers.put("drop_database", new NoSuchObjectException("sales"));
        answers.put("drop_table_with_environment_context", new NoSuchObjectException("orders"));
        hms.dropDatabase("sales", false, true, true);
        hms.dropTable("sales", "orders", false, true);
        assertThatThrownBy(() -> hms.dropDatabase("sales", false, false, true))
                .isInstanceOf(NoSuchObjectException.class);
        assertThatThrownBy(() -> hms.dropTable("sales", "orders", false, false))
                .isInstanceOf(NoSuchObjectException.class);
        // cascade is passed through: the metastore drops the tables itself.
        assertThat(args.get(0)).containsExactly("sales", false, true);
    }

    @Test
    void notificationsAreReturnedWithTheirGaps() throws Exception {
        // Hive's own client throws on a gap in event ids; DR's stream
        // detects the gap itself and halts with an operator-facing error.
        NotificationEvent e45 = new NotificationEvent(45L, 0, "CREATE_TABLE", "{}");
        answers.put("get_next_notification", new NotificationEventResponse(List.of(e45)));
        NotificationEventResponse rsp = hms.getNextNotification(41L, 500);
        assertThat(rsp.getEvents()).containsExactly(e45);
        NotificationEventRequest req = (NotificationEventRequest) args.get(0)[0];
        assertThat(req.getLastEvent()).isEqualTo(41L);
        assertThat(req.getMaxEvents()).isEqualTo(500);
    }

    private static Set<String> hive31Rpcs() throws IOException {
        try (InputStream in = HmsClientTest.class.getResourceAsStream("/hive-3.1.3-thrift-rpcs.txt")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).lines()
                    .filter(l -> !l.isBlank() && !l.startsWith("#"))
                    .collect(Collectors.toCollection(TreeSet::new));
        }
    }

    @FunctionalInterface
    private interface Call {
        void run() throws Exception;
    }
}
