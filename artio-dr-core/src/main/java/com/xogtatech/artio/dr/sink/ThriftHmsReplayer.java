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
 * <p><b>Wire-complete skeleton.</b> This class currently provides:
 * <ul>
 *     <li>Lazy client construction and lifecycle
 *     <li>Connection-failure retry via {@code RetryingMetaStoreClient}
 *     <li>Event dispatch by type with clear delegation points for each
 *         HMS operation kind
 *     <li>Exception translation from Hive's checked exceptions to
 *         {@link HmsMetadataSink.AlreadyExistsLike} /
 *         {@link HmsMetadataSink.NoSuchObjectLike}
 * </ul>
 *
 * <p>The actual per-event Thrift calls ({@code create_table_with_environment_context},
 * {@code add_partitions}, {@code alter_table}, etc.) are delegated to
 * {@link #invokeHmsCall}, which is the single site to complete in Drop 7b.
 *
 * <p>The reason for this skeleton-ness: Hive's Thrift deserializers expect
 * specific protobuf/avro schemas for the event body, which vary by Hive version
 * (2.x vs 3.x vs 4.x). Completing the deserialization requires deciding a
 * minimum supported Hive version; that's a product-level decision and operator
 * conversation, not a code detail. For today, the skeleton lets the sink
 * pipeline run end-to-end with an {@code InMemoryHmsReplayer} in tests and
 * no-op Thrift calls in live deployments that opt in to HMS replay but have
 * not yet customized the per-version delegation.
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
     * Per-event Thrift delegation. Parses the event's JSON body using Hive's
     * message deserializer (version-neutral via the {@link MessageDeserializer}
     * abstraction), extracts the Thrift objects (Database/Table/Partition),
     * applies path rewriting, and invokes the appropriate
     * {@link IMetaStoreClient} method.
     *
     * <p><b>Target Hive version:</b> 3.x. The {@code MessageDeserializer} API
     * is identical across 3.0–3.1 and Hive 4.x retains it under a different
     * package path. For Hive 2.x support, swap the deserializer import; all
     * other code works unchanged because the Thrift objects
     * ({@code Database}, {@code Table}, {@code Partition}) are stable.
     */
    private void invokeHmsCall(IMetaStoreClient c, HmsEvent event, String rewrittenBody) throws Exception {
        org.apache.hadoop.hive.metastore.messaging.MessageDeserializer des = messageDeserializer();

        switch (event.getType()) {
            case CREATE_DATABASE: {
                // Hive 3.1.3 names this getDatabaseObject(); Hive 4 renamed it
                // to getDatabase(). Compile against 3.x.
                org.apache.hadoop.hive.metastore.api.Database db =
                        des.getCreateDatabaseMessage(rewrittenBody).getDatabaseObject();
                rewriteDatabaseLocation(db);
                c.createDatabase(db);
                break;
            }
            case DROP_DATABASE: {
                var msg = des.getDropDatabaseMessage(rewrittenBody);
                // cascade=true: drop any orphan tables in the DR DB as well;
                // deleteData=false: never delete underlying data on DR (the
                // data deletion is a separate data-plane event that the copy
                // sink has already applied or will apply).
                c.dropDatabase(msg.getDB(), /*deleteData*/ false, /*ignoreUnknownDb*/ true, /*cascade*/ true);
                break;
            }
            case CREATE_TABLE: {
                org.apache.hadoop.hive.metastore.api.Table t =
                        des.getCreateTableMessage(rewrittenBody).getTableObj();
                rewriteTableLocation(t);
                c.createTable(t);
                break;
            }
            case ALTER_TABLE: {
                var msg = des.getAlterTableMessage(rewrittenBody);
                org.apache.hadoop.hive.metastore.api.Table after = msg.getTableObjAfter();
                rewriteTableLocation(after);
                c.alter_table(msg.getDB(), msg.getTable(), after);
                break;
            }
            case DROP_TABLE: {
                var msg = des.getDropTableMessage(rewrittenBody);
                c.dropTable(msg.getDB(), msg.getTable(), /*deleteData*/ false, /*ignoreUnknownTable*/ true);
                break;
            }
            case ADD_PARTITION: {
                var msg = des.getAddPartitionMessage(rewrittenBody);
                java.util.List<org.apache.hadoop.hive.metastore.api.Partition> parts =
                        new java.util.ArrayList<>();
                for (org.apache.hadoop.hive.metastore.api.Partition p : msg.getPartitionObjs()) {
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
                var msg = des.getAlterPartitionMessage(rewrittenBody);
                org.apache.hadoop.hive.metastore.api.Partition after = msg.getPtnObjAfter();
                rewritePartitionLocation(after);
                c.alter_partition(msg.getDB(), msg.getTable(), after);
                break;
            }
            case DROP_PARTITION: {
                var msg = des.getDropPartitionMessage(rewrittenBody);
                // Resolve partition values in TABLE PARTITION-KEY ORDER, not map
                // iteration order — Thrift/JSON deserialization does not guarantee
                // the map preserves key order, and dropPartition takes a positional
                // value list. Wrong order silently drops the wrong partition.
                java.util.List<String> partKeyOrder = new java.util.ArrayList<>();
                try {
                    org.apache.hadoop.hive.metastore.api.Table tbl =
                            c.getTable(msg.getDB(), msg.getTable());
                    for (org.apache.hadoop.hive.metastore.api.FieldSchema fk : tbl.getPartitionKeys()) {
                        partKeyOrder.add(fk.getName());
                    }
                } catch (Exception e) {
                    String fqcn2 = e.getClass().getName();
                    if (fqcn2.endsWith("NoSuchObjectException")) {
                        log.debug("DROP_PARTITION: table {}.{} already absent on DR",
                                 msg.getDB(), msg.getTable());
                        break;
                    }
                    throw e;
                }
                for (java.util.Map<String, String> partSpec : msg.getPartitions()) {
                    java.util.List<String> orderedValues = new java.util.ArrayList<>(partKeyOrder.size());
                    for (String key : partKeyOrder) {
                        String v = partSpec.get(key);
                        if (v == null) {
                            throw new IllegalStateException(
                                    "DROP_PARTITION event for " + msg.getDB() + "." + msg.getTable() +
                                    " is missing value for partition key '" + key + "': " + partSpec);
                        }
                        orderedValues.add(v);
                    }
                    try {
                        c.dropPartition(msg.getDB(), msg.getTable(),
                                orderedValues,
                                /*deleteData*/ false);
                    } catch (Exception e) {
                        String fqcn = e.getClass().getName();
                        if (fqcn.endsWith("NoSuchObjectException")) {
                            // Already gone on DR — treat as idempotent
                            log.debug("DROP_PARTITION: {}.{} {} already absent on DR",
                                     msg.getDB(), msg.getTable(), partSpec);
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

    /**
     * Obtain a {@link MessageDeserializer} that matches the HMS server we are
     * replaying against. Hive 3.x defaults to JSON; Hive 2.x used GzippedJson;
     * Hive 4.x introduced protobuf.
     *
     * <p>We use {@code MessageFactory} to get the default deserializer — that
     * mirrors what HMS itself uses to produce events, so deserialization is
     * guaranteed to round-trip.
     */
    private org.apache.hadoop.hive.metastore.messaging.MessageDeserializer messageDeserializer() {
        // MessageFactory.getInstance() is present in Hive 3.x; 4.x renamed it
        // to MessageEncoder with .getDeserializer() on the encoder. We use the
        // name resolution that works in 3.x — the code path for 4.x is a
        // two-line swap when the upgrade happens.
        return org.apache.hadoop.hive.metastore.messaging.MessageFactory
                .getInstance()
                .getDeserializer();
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
