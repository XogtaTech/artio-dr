// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.hms;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaHookLoader;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.RetryingMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.thrift.TException;

import java.util.List;
import java.util.Objects;

/**
 * The metastore calls Artio DR makes, and nothing else.
 *
 * <p>Each method maps to one {@link HmsMetaStoreClient} override, which
 * issues a Thrift RPC that Hive 3.1 and Hive 4 metastores both serve; DR's
 * code holds this type rather than {@link IMetaStoreClient}, so it cannot
 * reach a Hive 4-only RPC by accident. {@link #connect} wraps the client in
 * Hive's {@link RetryingMetaStoreClient}, which re-logs a Kerberos keytab
 * login in before it expires and reconnects after a transport failure.
 *
 * <p>Configuration is read the way Hive's metastore client reads it:
 * {@code hive-site.xml}, {@code hivemetastore-site.xml} and {@code
 * metastore-site.xml} on the classpath, then {@code hive.*} and {@code
 * metastore.*} system properties ({@code hive.metastore.sasl.enabled},
 * {@code hive.metastore.kerberos.principal} and the rest).
 */
public final class HmsClient implements AutoCloseable {

    private final IMetaStoreClient msc;

    public HmsClient(IMetaStoreClient msc) {
        this.msc = Objects.requireNonNull(msc);
    }

    /** Connects to the metastore at {@code uri} (a {@code thrift://} URI, or several, comma-separated). */
    public static HmsClient connect(String uri) throws TException {
        Configuration conf = MetastoreConf.newMetastoreConf();
        MetastoreConf.setVar(conf, MetastoreConf.ConfVars.THRIFT_URIS, uri);
        IMetaStoreClient msc = RetryingMetaStoreClient.getProxy(conf,
                new Class<?>[] {Configuration.class, HiveMetaHookLoader.class, Boolean.class},
                new Object[] {conf, null, false},
                HmsMetaStoreClient.class.getName());
        return new HmsClient(msc);
    }

    public void createDatabase(Database db) throws TException { msc.createDatabase(db); }

    public Database getDatabase(String name) throws TException { return msc.getDatabase(name); }

    public List<String> getAllDatabases() throws TException { return msc.getAllDatabases(); }

    public void dropDatabase(String name, boolean deleteData, boolean ignoreUnknownDb, boolean cascade)
            throws TException {
        msc.dropDatabase(name, deleteData, ignoreUnknownDb, cascade);
    }

    public void createTable(Table table) throws TException { msc.createTable(table); }

    public Table getTable(String db, String table) throws TException { return msc.getTable(db, table); }

    public List<String> getAllTables(String db) throws TException { return msc.getAllTables(db); }

    public void alterTable(String db, String table, Table after) throws TException {
        msc.alter_table(db, table, after);
    }

    public void dropTable(String db, String table, boolean deleteData, boolean ignoreUnknownTable)
            throws TException {
        msc.dropTable(db, table, deleteData, ignoreUnknownTable);
    }

    /** Adds the partitions; with {@code ifNotExists} an existing one is not an error. */
    public void addPartitions(List<Partition> parts, boolean ifNotExists) throws TException {
        msc.add_partitions(parts, ifNotExists, false);
    }

    public void alterPartition(String db, String table, Partition after) throws TException {
        msc.alter_partition(db, table, after);
    }

    public boolean dropPartition(String db, String table, List<String> values, boolean deleteData)
            throws TException {
        return msc.dropPartition(db, table, values, deleteData);
    }

    public Partition getPartition(String db, String table, List<String> values) throws TException {
        return msc.getPartition(db, table, values);
    }

    public List<Partition> listPartitions(String db, String table, short max) throws TException {
        return msc.listPartitions(db, table, max);
    }

    public List<String> listPartitionNames(String db, String table, short max) throws TException {
        return msc.listPartitionNames(db, table, max);
    }

    public List<Partition> getPartitionsByNames(String db, String table, List<String> names) throws TException {
        return msc.getPartitionsByNames(db, table, names);
    }

    /** Up to {@code max} notification events after {@code lastEventId}, gaps included. */
    public NotificationEventResponse getNextNotification(long lastEventId, int max) throws TException {
        return msc.getNextNotification(lastEventId, max, null);
    }

    public CurrentNotificationEventId getCurrentNotificationEventId() throws TException {
        return msc.getCurrentNotificationEventId();
    }

    @Override
    public void close() {
        msc.close();
    }
}
