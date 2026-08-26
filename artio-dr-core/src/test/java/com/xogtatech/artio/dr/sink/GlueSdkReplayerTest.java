/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.sink;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validates the Hive → Glue object translations in {@link GlueSdkReplayer}.
 *
 * <p>We test the private translation methods via reflection rather than
 * exposing them; this keeps the production class's API minimal but still
 * allows verification that column types, storage descriptors, and
 * partition keys survive the conversion.
 *
 * <p>Tests that exercise the Glue SDK itself (real API calls) are out of
 * scope here — they require a live AWS account or a localstack
 * fixture and belong in an integration test suite rather than a unit test.
 */
class GlueSdkReplayerTest {

    @Test
    void translatesTableWithSdAndPartitionKeys() throws Exception {
        Table t = new Table();
        t.setDbName("sales");
        t.setTableName("orders");
        t.setOwner("hive");
        t.setTableType("MANAGED_TABLE");
        t.setParameters(Map.of("EXTERNAL", "FALSE", "numFiles", "3"));

        StorageDescriptor sd = new StorageDescriptor();
        sd.setLocation("hdfs://dr-nn:8020/warehouse/sales.db/orders");
        sd.setInputFormat("org.apache.hadoop.mapred.TextInputFormat");
        sd.setOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
        sd.setNumBuckets(0);
        sd.setCompressed(false);
        sd.setCols(List.of(
                new FieldSchema("order_id",  "bigint",         "primary key"),
                new FieldSchema("customer",  "string",          null),
                new FieldSchema("items",     "array<struct<sku:string,qty:int>>", "nested"),
                new FieldSchema("amount",    "decimal(18,4)",   null)));
        SerDeInfo si = new SerDeInfo();
        si.setName("orders_serde");
        si.setSerializationLib("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe");
        si.setParameters(Map.of("field.delim", "\u0001"));
        sd.setSerdeInfo(si);
        t.setSd(sd);

        t.setPartitionKeys(List.of(
                new FieldSchema("dt",     "string", null),
                new FieldSchema("region", "string", null)));

        // Invoke the private toTableInput via reflection (no live AWS client needed)
        GlueSdkReplayer replayer = instantiate();
        var method = GlueSdkReplayer.class
                .getDeclaredMethod("toTableInput", Table.class);
        method.setAccessible(true);
        var tableInput =
                (software.amazon.awssdk.services.glue.model.TableInput) method.invoke(replayer, t);

        assertThat(tableInput.name()).isEqualTo("orders");
        assertThat(tableInput.owner()).isEqualTo("hive");
        assertThat(tableInput.tableType()).isEqualTo("MANAGED_TABLE");

        var sdOut = tableInput.storageDescriptor();
        assertThat(sdOut.location()).isEqualTo("hdfs://dr-nn:8020/warehouse/sales.db/orders");
        assertThat(sdOut.inputFormat()).isEqualTo("org.apache.hadoop.mapred.TextInputFormat");

        // Column translation preserves complex types including decimal precision
        var cols = sdOut.columns();
        assertThat(cols).hasSize(4);
        assertThat(cols.get(0).name()).isEqualTo("order_id");
        assertThat(cols.get(0).type()).isEqualTo("bigint");
        assertThat(cols.get(0).comment()).isEqualTo("primary key");
        assertThat(cols.get(2).type()).isEqualTo("array<struct<sku:string,qty:int>>");
        assertThat(cols.get(3).type()).isEqualTo("decimal(18,4)");

        // Partition keys translated
        assertThat(tableInput.partitionKeys()).hasSize(2);
        assertThat(tableInput.partitionKeys().get(0).name()).isEqualTo("dt");
        assertThat(tableInput.partitionKeys().get(1).name()).isEqualTo("region");
    }

    @Test
    void omitsOptionalFieldsWhenNotSet() throws Exception {
        Table t = new Table();
        t.setTableName("bare");
        // Don't set owner, partition keys, storage descriptor, etc.

        GlueSdkReplayer replayer = instantiate();
        var method = GlueSdkReplayer.class
                .getDeclaredMethod("toTableInput", Table.class);
        method.setAccessible(true);
        var tableInput =
                (software.amazon.awssdk.services.glue.model.TableInput) method.invoke(replayer, t);

        assertThat(tableInput.name()).isEqualTo("bare");
        assertThat(tableInput.owner()).isNull();
        assertThat(tableInput.storageDescriptor()).isNull();
        // AWS SDK's builder returns an empty list rather than null for collection fields —
        // what matters is that we didn't call .partitionKeys() with null.
        assertThat(tableInput.hasPartitionKeys()).isFalse();
    }

    private GlueSdkReplayer instantiate() {
        // Build a replayer that never contacts AWS — we only need it for the
        // translation methods, which don't use the client.
        software.amazon.awssdk.services.glue.GlueClient mockClient =
                software.amazon.awssdk.services.glue.GlueClient.builder()
                        .region(software.amazon.awssdk.regions.Region.US_EAST_1)
                        .credentialsProvider(
                                software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider.create())
                        .build();
        return new GlueSdkReplayer(mockClient, "000000000000");
    }
}
