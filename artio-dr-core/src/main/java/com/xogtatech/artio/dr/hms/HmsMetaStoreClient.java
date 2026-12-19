// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.hms;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaHookLoader;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.AddPartitionsRequest;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.NotificationEventRequest;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.thrift.TException;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

/**
 * Hive 4's {@link HiveMetaStoreClient} with every call Artio DR makes pinned
 * to a Thrift RPC that Hive 3.1 and Hive 4 metastores both serve.
 *
 * <p>Hive 4's client sends newer request-style RPCs for most calls
 * ({@code create_table_req}, {@code get_database_req}, {@code
 * drop_partition_req} and so on) and does not fall back when a Hive 3.1
 * metastore answers "Invalid method name". The overrides below issue the
 * RPCs both versions serve instead, on the connection Hive's client opened:
 * its SASL/Kerberos or delegation-token transport, SSL, URI selection and
 * {@code reconnect()} are all still Hive's. {@code HmsClientTest} holds each
 * call to the RPC list of Hive 3.1.3's {@code ThriftHiveMetastore}.
 *
 * <p>Only the methods {@link HmsClient} exposes are overridden; DR reaches
 * the metastore through that facade, so no other method is called.
 *
 * <p>{@code IMetaStoreClient} is declared again here because {@code
 * RetryingMetaStoreClient} builds its proxy from the interfaces this class
 * itself declares.
 */
public class HmsMetaStoreClient extends HiveMetaStoreClient implements IMetaStoreClient {

    private static final Field THRIFT_CLIENT;

    static {
        try {
            THRIFT_CLIENT = HiveMetaStoreClient.class.getDeclaredField("client");
            THRIFT_CLIENT.setAccessible(true);
        } catch (NoSuchFieldException e) {
            throw new ExceptionInInitializerError(
                    "HiveMetaStoreClient has no 'client' field; the Hive metastore client release changed: " + e);
        }
    }

    /** The constructor {@code RetryingMetaStoreClient.getProxy} calls. */
    public HmsMetaStoreClient(Configuration conf, HiveMetaHookLoader hookLoader, Boolean allowEmbedded)
            throws MetaException {
        super(conf, hookLoader, allowEmbedded);
    }

    /** The Thrift stub of the current connection; {@code reconnect()} replaces it. */
    ThriftHiveMetastore.Iface rpc() throws MetaException {
        Object stub;
        try {
            stub = THRIFT_CLIENT.get(this);
        } catch (IllegalAccessException e) {
            throw new MetaException("cannot reach the metastore connection: " + e);
        }
        if (stub == null) {
            throw new MetaException("not connected to a metastore");
        }
        return (ThriftHiveMetastore.Iface) stub;
    }

    // ── databases ─────────────────────────────────────────────────────────

    @Override
    public void createDatabase(Database db) throws TException {
        rpc().create_database(db);
    }

    @Override
    public Database getDatabase(String name) throws TException {
        return rpc().get_database(name);
    }

    @Override
    public List<String> getAllDatabases() throws TException {
        return rpc().get_all_databases();
    }

    @Override
    public void dropDatabase(String name, boolean deleteData, boolean ignoreUnknownDb, boolean cascade)
            throws TException {
        try {
            rpc().drop_database(name, deleteData, cascade);
        } catch (NoSuchObjectException e) {
            if (!ignoreUnknownDb) throw e;
        }
    }

    // ── tables ────────────────────────────────────────────────────────────

    @Override
    public void createTable(Table tbl) throws TException {
        rpc().create_table(tbl);
    }

    @Override
    public Table getTable(String dbName, String tableName) throws TException {
        return rpc().get_table_req(new GetTableRequest(dbName, tableName)).getTable();
    }

    @Override
    public List<String> getAllTables(String dbName) throws MetaException {
        try {
            return rpc().get_all_tables(dbName);
        } catch (MetaException e) {
            throw e;
        } catch (TException e) {
            MetaException wrapped = new MetaException(e.toString());
            wrapped.initCause(e);
            throw wrapped;
        }
    }

    @Override
    public void alter_table(String dbName, String tblName, Table table) throws TException {
        rpc().alter_table_with_environment_context(dbName, tblName, table, null);
    }

    @Override
    public void dropTable(String dbName, String tableName, boolean deleteData, boolean ignoreUnknownTable)
            throws TException {
        try {
            rpc().drop_table_with_environment_context(dbName, tableName, deleteData, null);
        } catch (NoSuchObjectException e) {
            if (!ignoreUnknownTable) throw e;
        }
    }

    // ── partitions ────────────────────────────────────────────────────────

    @Override
    public List<Partition> add_partitions(List<Partition> parts, boolean ifNotExists, boolean needResults)
            throws TException {
        if (parts == null || parts.stream().anyMatch(java.util.Objects::isNull)) {
            throw new MetaException("Partitions cannot be null.");
        }
        if (parts.isEmpty()) {
            return needResults ? new ArrayList<>() : null;
        }
        Partition first = parts.get(0);
        AddPartitionsRequest req = new AddPartitionsRequest(first.getDbName(), first.getTableName(), parts,
                ifNotExists);
        req.setNeedResult(needResults);
        List<Partition> added = rpc().add_partitions_req(req).getPartitions();
        return needResults ? added : null;
    }

    @Override
    public void alter_partition(String dbName, String tblName, Partition newPart) throws TException {
        rpc().alter_partition_with_environment_context(dbName, tblName, newPart, null);
    }

    @Override
    public boolean dropPartition(String dbName, String tblName, List<String> partVals, boolean deleteData)
            throws TException {
        return rpc().drop_partition_with_environment_context(dbName, tblName, partVals, deleteData, null);
    }

    @Override
    public Partition getPartition(String dbName, String tblName, List<String> partVals) throws TException {
        return rpc().get_partition(dbName, tblName, partVals);
    }

    @Override
    public List<Partition> listPartitions(String dbName, String tblName, short maxParts) throws TException {
        return rpc().get_partitions(dbName, tblName, maxParts);
    }

    @Override
    public List<String> listPartitionNames(String dbName, String tblName, short maxParts) throws TException {
        return rpc().get_partition_names(dbName, tblName, maxParts);
    }

    @Override
    public List<Partition> getPartitionsByNames(String dbName, String tblName, List<String> partNames)
            throws TException {
        return rpc().get_partitions_by_names(dbName, tblName, partNames);
    }

    // ── notification log ──────────────────────────────────────────────────

    /**
     * The events after {@code lastEventId}, as the metastore returns them.
     * Unlike Hive's client this does not throw on a gap in event ids: the
     * caller ({@code HmsEventStream}) detects a purged range itself and halts
     * with an operator-facing error.
     */
    @Override
    public NotificationEventResponse getNextNotification(long lastEventId, int maxEvents,
            IMetaStoreClient.NotificationFilter filter) throws TException {
        NotificationEventRequest req = new NotificationEventRequest(lastEventId);
        req.setMaxEvents(maxEvents);
        NotificationEventResponse rsp = rpc().get_next_notification(req);
        if (filter == null || rsp == null || rsp.getEvents() == null) return rsp;
        NotificationEventResponse filtered = new NotificationEventResponse(new ArrayList<>());
        rsp.getEvents().stream().filter(filter::accept).forEach(filtered::addToEvents);
        return filtered;
    }

    @Override
    public CurrentNotificationEventId getCurrentNotificationEventId() throws TException {
        return rpc().get_current_notificationEventId();
    }
}
