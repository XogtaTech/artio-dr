// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.HmsEvent;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.RetryingMetaStoreClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * Thrift-backed {@link HmsMetadataSink.HmsReplayer}.
 *
 * <p>Wraps {@code IMetaStoreClient} (Hive's standard interface for HMS Thrift
 * RPCs). Uses {@code RetryingMetaStoreClient} for transient connection recovery.
 *
 * <p><b>What it replays.</b> {@link #invokeHmsCall} reads each notification
 * body with {@link HiveNotificationMessages} (Hive 3.1's JSON message format,
 * read with Jackson 2 and Thrift) and makes the matching metastore call:
 * create and drop database; create, alter and drop table; add, alter and drop
 * partition, with table and partition locations rewritten for the DR side.
 * Replays are idempotent: an object already present, or already absent, is
 * not an error. INSERT and other event kinds carry no metadata change to
 * replay and are skipped. {@code HmsMetadataSinkTest} covers the sink around
 * it with an in-memory replayer; {@code HiveNotificationMessagesTest} drives
 * these metastore calls with notification bodies written by Hive 3.1.3,
 * against a recording client.
 */
public final class ThriftHmsReplayer implements HmsMetadataSink.HmsReplayer {

    private static final Logger log = LoggerFactory.getLogger(ThriftHmsReplayer.class);

    private final String   hmsUri;
    private final HiveConf hiveConf;
    private final LocationRewrite locationRewrite;   // null disables deep rewriting
    private volatile IMetaStoreClient client;

    public ThriftHmsReplayer(String hmsUri) {
        this(hmsUri, (LocationRewrite) null);
    }

    /** Backward-compatible prefix-mode constructor. */
    public ThriftHmsReplayer(String hmsUri, String sourcePrefix, String targetPrefix) {
        this(hmsUri, sourcePrefix == null || targetPrefix == null
                ? null : LocationRewrite.prefix(sourcePrefix, targetPrefix));
    }

    /**
     * @param locationRewrite object-level rewrite applied after
     *                        deserialization (genuine defense in depth behind
     *                        the raw-JSON rewrite in HmsMetadataSink); null
     *                        disables the deep pass
     */
    public ThriftHmsReplayer(String hmsUri, LocationRewrite locationRewrite) {
        this.hmsUri = Objects.requireNonNull(hmsUri);
        this.hiveConf = new HiveConf();
        this.hiveConf.setVar(HiveConf.ConfVars.METASTOREURIS, hmsUri);
        this.locationRewrite = locationRewrite;
    }

    @Override
    public synchronized void apply(HmsEvent event, String rewrittenBody) throws Exception {
        IMetaStoreClient c = ensureClient();
        try {
            invokeHmsCall(c, event, rewrittenBody);
        } catch (Exception e) {
            // Translate common Hive-Thrift exceptions to our AlreadyExists/NoSuchObject
            // markers. Class-name-based dispatch avoids compile-time dependencies on
            // Hive's exception class hierarchy (which has shifted between versions).
            String fqcn = e.getClass().getName();
            if (fqcn.endsWith("AlreadyExistsException")) {
                throw new HmsMetadataSink.AlreadyExistsLike(e.getMessage());
            }
            if (fqcn.endsWith("NoSuchObjectException")
                    || fqcn.endsWith("InvalidObjectException")) {
                throw new HmsMetadataSink.NoSuchObjectLike(e.getMessage());
            }
            // Transient thrift error — drop the client so the next call reconnects
            closeSilently();
            throw e;
        }
    }

    /**
     * Per-event Thrift delegation. Reads the event's JSON body with
     * {@link HiveNotificationMessages} (the Hive 3.1 JSON message format),
     * extracts the Thrift objects (Database/Table/Partition), applies path
     * rewriting, and invokes the appropriate {@link IMetaStoreClient} method.
     */
    void invokeHmsCall(IMetaStoreClient c, HmsEvent event, String rewrittenBody) throws Exception {
        switch (event.getType()) {
            case CREATE_DATABASE: {
                org.apache.hadoop.hive.metastore.api.Database db =
                        HiveNotificationMessages.createDatabase(rewrittenBody);
                rewriteDatabaseLocation(db);
                c.createDatabase(db);
                break;
            }
            case DROP_DATABASE: {
                String dbName = HiveNotificationMessages.dropDatabase(rewrittenBody);
                // cascade=true: drop any orphan tables in the DR DB as well;
                // deleteData=false: never delete underlying data on DR (the
                // data deletion is a separate data-plane event that the copy
                // sink has already applied or will apply).
                c.dropDatabase(dbName, /*deleteData*/ false, /*ignoreUnknownDb*/ true, /*cascade*/ true);
                break;
            }
            case CREATE_TABLE: {
                org.apache.hadoop.hive.metastore.api.Table t =
                        HiveNotificationMessages.createTable(rewrittenBody);
                rewriteTableLocation(t);
                c.createTable(t);
                break;
            }
            case ALTER_TABLE: {
                var msg = HiveNotificationMessages.alterTable(rewrittenBody);
                org.apache.hadoop.hive.metastore.api.Table after = msg.after();
                rewriteTableLocation(after);
                c.alter_table(msg.db(), msg.table(), after);
                break;
            }
            case DROP_TABLE: {
                var msg = HiveNotificationMessages.dropTable(rewrittenBody);
                c.dropTable(msg.db(), msg.table(), /*deleteData*/ false, /*ignoreUnknownTable*/ true);
                break;
            }
            case ADD_PARTITION: {
                var msg = HiveNotificationMessages.addPartition(rewrittenBody);
                java.util.List<org.apache.hadoop.hive.metastore.api.Partition> parts =
                        new java.util.ArrayList<>();
                for (org.apache.hadoop.hive.metastore.api.Partition p : msg.partitions()) {
                    rewritePartitionLocation(p);
                    parts.add(p);
                }
                // add_partitions(list, ifNotExists=true, needResult=false):
                // ifNotExists=true makes this idempotent — we won't throw on
                // partitions that already exist on DR (idempotency handled at
                // this lower level instead of via HmsMetadataSink's swallow).
                c.add_partitions(parts, /*ifNotExists*/ true, /*needResult*/ false);
                break;
            }
            case ALTER_PARTITION: {
                var msg = HiveNotificationMessages.alterPartition(rewrittenBody);
                org.apache.hadoop.hive.metastore.api.Partition after = msg.after();
                rewritePartitionLocation(after);
                c.alter_partition(msg.db(), msg.table(), after);
                break;
            }
            case DROP_PARTITION: {
                var msg = HiveNotificationMessages.dropPartition(rewrittenBody);
                // Resolve partition values in TABLE PARTITION-KEY ORDER, not map
                // iteration order — Thrift/JSON deserialization does not guarantee
                // the map preserves key order, and dropPartition takes a positional
                // value list. Wrong order silently drops the wrong partition.
                java.util.List<String> partKeyOrder = new java.util.ArrayList<>();
                try {
                    org.apache.hadoop.hive.metastore.api.Table tbl =
                            c.getTable(msg.db(), msg.table());
                    for (org.apache.hadoop.hive.metastore.api.FieldSchema fk : tbl.getPartitionKeys()) {
                        partKeyOrder.add(fk.getName());
                    }
                } catch (Exception e) {
                    String fqcn2 = e.getClass().getName();
                    if (fqcn2.endsWith("NoSuchObjectException")) {
                        log.debug("DROP_PARTITION: table {}.{} already absent on DR",
                                 msg.db(), msg.table());
                        break;
                    }
                    throw e;
                }
                for (java.util.Map<String, String> partSpec : msg.partitions()) {
                    java.util.List<String> orderedValues = new java.util.ArrayList<>(partKeyOrder.size());
                    for (String key : partKeyOrder) {
                        String v = partSpec.get(key);
                        if (v == null) {
                            throw new IllegalStateException(
                                    "DROP_PARTITION event for " + msg.db() + "." + msg.table() +
                                    " is missing value for partition key '" + key + "': " + partSpec);
                        }
                        orderedValues.add(v);
                    }
                    try {
                        c.dropPartition(msg.db(), msg.table(),
                                orderedValues,
                                /*deleteData*/ false);
                    } catch (Exception e) {
                        String fqcn = e.getClass().getName();
                        if (fqcn.endsWith("NoSuchObjectException")) {
                            // Already gone on DR — treat as idempotent
                            log.debug("DROP_PARTITION: {}.{} {} already absent on DR",
                                     msg.db(), msg.table(), partSpec);
                            continue;
                        }
                        throw e;
                    }
                }
                break;
            }
            case INSERT:
            case OTHER:
            default:
                // Caller already filtered these out
                break;
        }
    }

    // ── Path rewriting ─────────────────────────────────────────────────────

    private static final String SD_LOCATION_FIELD = "location";

    private void rewriteDatabaseLocation(org.apache.hadoop.hive.metastore.api.Database db) {
        if (db == null) return;
        if (db.isSetLocationUri()) {
            db.setLocationUri(rewritePath(db.getLocationUri()));
        }
        // managedLocationUri exists only in Hive 4+; Hive 3.1.3 (our
        // compile-time dependency) has no such field. Rewrite reflectively so
        // the same binary works on both — absent on Hive 3 is a no-op.
        try {
            java.lang.reflect.Method isSet = db.getClass().getMethod("isSetManagedLocationUri");
            if ((Boolean) isSet.invoke(db)) {
                java.lang.reflect.Method get = db.getClass().getMethod("getManagedLocationUri");
                String uri = (String) get.invoke(db);
                if (uri != null) {
                    java.lang.reflect.Method set = db.getClass().getMethod(
                            "setManagedLocationUri", String.class);
                    set.invoke(db, rewritePath(uri));
                }
            }
        } catch (NoSuchMethodException ignored) {
            // Hive 3 — no managed location concept
        } catch (ReflectiveOperationException e) {
            log.warn("Failed to rewrite managedLocationUri for database {}", db.getName(), e);
        }
    }

    private void rewriteTableLocation(org.apache.hadoop.hive.metastore.api.Table t) {
        if (t == null || t.getSd() == null) return;
        var sd = t.getSd();
        if (sd.isSetLocation()) {
            sd.setLocation(rewritePath(sd.getLocation()));
        }
    }

    private void rewritePartitionLocation(org.apache.hadoop.hive.metastore.api.Partition p) {
        if (p == null || p.getSd() == null) return;
        var sd = p.getSd();
        if (sd.isSetLocation()) {
            sd.setLocation(rewritePath(sd.getLocation()));
        }
    }

    private String rewritePath(String path) {
        // Genuine defense in depth behind the raw-JSON string rewrite in
        // HmsMetadataSink: the JSON rewrite can miss encoded location forms;
        // this object-level pass runs after deserialization when the value
        // is a plain URI string again. Delegates to the shared
        // LocationRewrite so PREFIX and RELATIVE semantics stay identical
        // across the raw and object layers.
        if (path == null || locationRewrite == null) return path;
        return locationRewrite.rewriteLocation(path);
    }

    private synchronized IMetaStoreClient ensureClient() throws Exception {
        if (client != null) return client;
        log.info("Opening HMS client to {}", hmsUri);
        client = RetryingMetaStoreClient.getProxy(hiveConf, false);
        return client;
    }

    private synchronized void closeSilently() {
        if (client == null) return;
        try { client.close(); } catch (Exception ignored) {}
        client = null;
    }

    @Override
    public synchronized void close() {
        closeSilently();
    }
}
