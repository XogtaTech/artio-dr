// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.compat;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Iceberg 1.5.2 (Cloudera Base on premises 7.3.1 SP3's) on a Hive 3.1
 * metastore, run by run.sh inside apache/hive:3.1.3 on Java 17 (Hive 3.1.3
 * and Hadoop 3.1 jars, plus iceberg-hive-runtime 1.5.2).
 *
 * <p>{@code write <metastore> <warehouse>}: creates {@code lake.events}
 * through HiveCatalog and commits two appends of Parquet files.
 * {@code read <metastore> <rows> <idSum>}: loads the table through
 * HiveCatalog and reads every row of its current snapshot.
 */
public final class IcebergTableCheck {
    static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()));
    static final TableIdentifier ID = TableIdentifier.of("lake", "events");

    public static void main(String[] a) throws Exception {
        HiveCatalog catalog = new HiveCatalog();
        catalog.setConf(new Configuration());
        Map<String, String> props = new HashMap<>();
        props.put("uri", a[1]);
        if (a[0].equals("write")) {
            props.put("warehouse", a[2]);
        }
        catalog.initialize("hive", props);
        if (a[0].equals("write")) {
            catalog.createNamespace(Namespace.of("lake"),
                    Collections.singletonMap("location", a[2] + "/lake.db"));
            Table table = catalog.createTable(ID, SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("region").build());
            append(table, 0, 100, "eu-west");
            append(table, 100, 150, "us-east");
            table.refresh();
            System.out.println("ICEBERG_WRITE table=" + ID + " snapshots=" + count(table.snapshots())
                    + " metadata=" + ((org.apache.iceberg.BaseTable) table).operations().current().metadataFileLocation());
        } else {
            long rows = Long.parseLong(a[2]);
            long idSum = Long.parseLong(a[3]);
            Table table = catalog.loadTable(ID);
            long n = 0, sum = 0;
            try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
                for (Record r : records) {
                    n++;
                    sum += (Long) r.getField("id");
                }
            }
            if (n != rows || sum != idSum) {
                throw new AssertionError("read " + n + " rows (id sum " + sum + "), expected " + rows + " (" + idSum + ")");
            }
            System.out.println("ICEBERG_READ=PASS table=" + ID + " rows=" + n + " idSum=" + sum + " snapshots="
                    + count(table.snapshots()) + " metadata="
                    + ((org.apache.iceberg.BaseTable) table).operations().current().metadataFileLocation());
        }
    }

    static void append(Table table, long from, long to, String region) throws Exception {
        GenericAppenderFactory factory = new GenericAppenderFactory(table.schema(), table.spec());
        GenericRecord partition = GenericRecord.create(table.spec().partitionType());
        partition.set(0, region);
        org.apache.iceberg.PartitionKey key = new org.apache.iceberg.PartitionKey(table.spec(), table.schema());
        GenericRecord row = GenericRecord.create(table.schema());
        row.setField("region", region);
        key.partition(row);
        OutputFile out = table.io().newOutputFile(table.locationProvider().newDataLocation(
                table.spec(), key, UUID.randomUUID() + ".parquet"));
        DataWriter<Record> writer = factory.newDataWriter(
                org.apache.iceberg.encryption.EncryptedFiles.encryptedOutput(out, org.apache.iceberg.encryption.EncryptionKeyMetadata.EMPTY), FileFormat.PARQUET, key);
        try {
            for (long i = from; i < to; i++) {
                GenericRecord r = GenericRecord.create(table.schema());
                r.setField("id", i);
                r.setField("region", region);
                writer.write(r);
            }
        } finally {
            writer.close();
        }
        DataFile file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
    }

    static int count(Iterable<Snapshot> snapshots) {
        int n = 0;
        for (Snapshot ignored : snapshots) n++;
        return n;
    }
}
