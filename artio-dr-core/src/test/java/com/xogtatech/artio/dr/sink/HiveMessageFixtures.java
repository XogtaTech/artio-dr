// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Order;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PrincipalType;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.SkewedInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The metastore objects behind the notification bodies in
 * {@code src/test/resources/hive-notifications}.
 *
 * <p>Those bodies were written by Hive 3.1.3's own {@code JSONMessageFactory}
 * (the class {@code DbNotificationListener} uses) from exactly these objects:
 * <ul>
 *   <li>{@code create-database.json}: {@code buildCreateDatabaseMessage(database())}</li>
 *   <li>{@code drop-database.json}: {@code buildDropDatabaseMessage(database())}</li>
 *   <li>{@code create-table.json}: {@code buildCreateTableMessage(table(), files)}</li>
 *   <li>{@code alter-table.json}: {@code buildAlterTableMessage(table(), tableAfter(), false)}</li>
 *   <li>{@code drop-table.json}: {@code buildDropTableMessage(table())}</li>
 *   <li>{@code add-partition.json}: {@code buildAddPartitionMessage(table(), partitions(), files)}</li>
 *   <li>{@code alter-partition.json}: {@code buildAlterPartitionMessage(table(), partitions()[0], partitionAfter(), false)}</li>
 *   <li>{@code drop-partition.json}: {@code buildDropPartitionMessage(table(), partitions())}</li>
 * </ul>
 * Hive's own {@code JSONMessageDeserializer} read every one of them back to
 * objects equal to these; {@code HiveNotificationMessagesTest} holds
 * {@link HiveNotificationMessages} to the same result.
 */
final class HiveMessageFixtures {

    private HiveMessageFixtures() {}

    static final String PRIMARY = "hdfs://primary-nn:8020";

    static String body(String name) {
        try (InputStream in = HiveMessageFixtures.class.getResourceAsStream("/hive-notifications/" + name)) {
            if (in == null) throw new IllegalStateException("missing fixture " + name);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    static Database database() {
        Database db = new Database();
        db.setName("sales");
        db.setDescription("Ventes — région été ✓ \"quoted\" \\ back");
        db.setLocationUri(PRIMARY + "/warehouse/sales.db");
        Map<String, String> params = new LinkedHashMap<>();
        params.put("owner.team", "finance");
        params.put("tab\tnewline\n", "\u0001ctrl");
        db.setParameters(params);
        db.setOwnerName("hive");
        db.setOwnerType(PrincipalType.USER);
        return db;
    }

    static Table table() {
        Table t = new Table();
        t.setDbName("sales");
        t.setTableName("orders");
        t.setOwner("hive");
        t.setCreateTime(1_766_102_400);
        t.setLastAccessTime(0);
        t.setRetention(0);
        t.setTableType("EXTERNAL_TABLE");
        Map<String, String> params = new LinkedHashMap<>();
        params.put("EXTERNAL", "TRUE");
        params.put("numFiles", "3");
        params.put("comment", "orders — ünicöde");
        t.setParameters(params);
        t.setSd(sd(PRIMARY + "/warehouse/sales.db/orders"));
        t.setPartitionKeys(List.of(
                new FieldSchema("dt", "string", "load date"),
                new FieldSchema("region", "string", null)));
        return t;
    }

    static Table tableAfter() {
        Table t = table();
        t.getParameters().put("numFiles", "4");
        t.getSd().getCols().add(new FieldSchema("channel", "varchar(32)", "added"));
        t.getSd().setLocation(PRIMARY + "/warehouse/sales.db/orders_v2");
        return t;
    }

    static List<Partition> partitions() {
        return List.of(
                partition(List.of("2026-12-19", "eu-west")),
                partition(List.of("2026-12-19", "us-east")));
    }

    static Partition partitionAfter() {
        Partition p = partition(List.of("2026-12-19", "eu-west"));
        p.getParameters().put("numRows", "42");
        p.getSd().setLocation(PRIMARY + "/warehouse/sales.db/orders/dt=2026-12-19/region=eu-west-r1");
        return p;
    }

    private static Partition partition(List<String> values) {
        Partition p = new Partition();
        p.setDbName("sales");
        p.setTableName("orders");
        p.setValues(values);
        p.setCreateTime(1_766_102_500);
        p.setLastAccessTime(0);
        Map<String, String> params = new LinkedHashMap<>();
        params.put("numFiles", "1");
        p.setParameters(params);
        p.setSd(sd(PRIMARY + "/warehouse/sales.db/orders/dt=" + values.get(0) + "/region=" + values.get(1)));
        return p;
    }

    private static StorageDescriptor sd(String location) {
        StorageDescriptor sd = new StorageDescriptor();
        sd.setCols(new java.util.ArrayList<>(List.of(
                new FieldSchema("order_id", "bigint", "primary key"),
                new FieldSchema("customer", "string", null),
                new FieldSchema("items", "array<struct<sku:string,qty:int>>", "nested"),
                new FieldSchema("amount", "decimal(18,4)", null))));
        sd.setLocation(location);
        sd.setInputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat");
        sd.setOutputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat");
        sd.setCompressed(false);
        sd.setNumBuckets(4);
        SerDeInfo si = new SerDeInfo();
        si.setName("orders_serde");
        si.setSerializationLib("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe");
        Map<String, String> sp = new LinkedHashMap<>();
        sp.put("field.delim", "\u0001");
        sp.put("serialization.format", "1");
        si.setParameters(sp);
        sd.setSerdeInfo(si);
        sd.setBucketCols(List.of("order_id"));
        sd.setSortCols(List.of(new Order("order_id", 1)));
        sd.setParameters(new LinkedHashMap<>(Map.of("orc.bloom.filter.columns", "customer")));
        SkewedInfo sk = new SkewedInfo();
        sk.setSkewedColNames(List.of());
        sk.setSkewedColValues(List.of());
        sk.setSkewedColValueLocationMaps(Map.of());
        sd.setSkewedInfo(sk);
        sd.setStoredAsSubDirectories(false);
        return sd;
    }
}
