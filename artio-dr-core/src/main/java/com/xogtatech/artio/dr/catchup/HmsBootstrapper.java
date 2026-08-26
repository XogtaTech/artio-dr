/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.common.PathFilter;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Full-metastore bootstrap: walks every database/table/partition on the
 * primary HMS and creates the corresponding objects on the DR HMS with
 * locations rewritten. This is the HMS counterpart of the FSImage seed —
 * the missing piece that live notification replay cannot provide:
 *
 * <ul>
 *   <li><b>Initial enablement</b> on an existing cluster: the notification
 *       log only carries changes made after enablement; pre-existing
 *       metadata must be walked.</li>
 *   <li><b>Gap recovery</b>: the notification log is purged after
 *       {@code hive.metastore.event.db.listener.timetolive} (default 1 day).
 *       An outage longer than that loses events irrecoverably; the only
 *       correct recovery is a re-walk.</li>
 * </ul>
 *
 * <h2>Consistency model</h2>
 *
 * The walk is NOT a point-in-time snapshot — concurrent DDL on the primary
 * during the walk can be missed. The protocol below closes that window:
 * <ol>
 *   <li>Record the primary's current notification id: {@code startEventId}.</li>
 *   <li>Walk and replay all databases/tables/partitions (this class).</li>
 *   <li>Set the HMS watermark to {@code startEventId} and resume live
 *       notification replay from there. DDL that raced the walk appears in
 *       the notification log after {@code startEventId} and is replayed;
 *       idempotent creates (ifNotExists / AlreadyExists-swallow) make the
 *       overlap harmless.</li>
 * </ol>
 * {@link #run()} implements steps 1–2 and returns the id for step 3.
 *
 * <h2>Scope</h2>
 *
 * Databases, tables (external + views), and partitions. ACID/managed
 * transactional tables are skipped per the project-wide ACID exclusion.
 * Functions/UDFs, roles and grants are out of scope (Ranger/authorization
 * replication is a separate concern).
 */
public final class HmsBootstrapper {

    private static final Logger log = LoggerFactory.getLogger(HmsBootstrapper.class);

    /** Partition batch size for listPartitions/add_partitions round-trips. */
    private static final short PARTITION_BATCH = 1000;

    private final String     sourceHmsUri;
    private final String     targetHmsUri;
    private final com.xogtatech.artio.dr.sink.LocationRewrite locationRewrite;
    private final PathFilter pathFilter;

    /** Prefix-mode convenience constructor (original signature). */
    public HmsBootstrapper(String sourceHmsUri, String targetHmsUri,
                           String sourcePrefix, String targetPrefix,
                           PathFilter pathFilter) {
        this(sourceHmsUri, targetHmsUri,
             com.xogtatech.artio.dr.sink.LocationRewrite.prefix(
                     Objects.requireNonNull(sourcePrefix),
                     Objects.requireNonNull(targetPrefix)),
             pathFilter);
    }

    public HmsBootstrapper(String sourceHmsUri, String targetHmsUri,
                           com.xogtatech.artio.dr.sink.LocationRewrite locationRewrite,
                           PathFilter pathFilter) {
        this.sourceHmsUri    = Objects.requireNonNull(sourceHmsUri);
        this.targetHmsUri    = Objects.requireNonNull(targetHmsUri);
        this.locationRewrite = Objects.requireNonNull(locationRewrite);
        this.pathFilter      = pathFilter == null ? PathFilter.ALLOW_ALL : pathFilter;
    }

    /** Outcome summary + the notification id to resume live replay from. */
    public static final class Result {
        public final long resumeFromEventId;
        public final int databases, tables, partitions, skippedAcid, skippedFiltered;
        Result(long id, int d, int t, int p, int acid, int filtered) {
            this.resumeFromEventId = id;
            this.databases = d; this.tables = t; this.partitions = p;
            this.skippedAcid = acid; this.skippedFiltered = filtered;
        }
        @Override public String toString() {
            return "HmsBootstrap{resumeFrom=" + resumeFromEventId +
                   ", db=" + databases + ", tables=" + tables + ", partitions=" + partitions +
                   ", skippedAcid=" + skippedAcid + ", skippedFiltered=" + skippedFiltered + "}";
        }
    }

    public Result run() throws Exception {
        IMetaStoreClient src = client(sourceHmsUri);
        IMetaStoreClient dst = client(targetHmsUri);
        try {
            // Step 1: pin the resume point BEFORE walking, so DDL racing the
            // walk is re-delivered by the notification log afterwards.
            CurrentNotificationEventId current = src.getCurrentNotificationEventId();
            long resumeFrom = current == null ? 0L : current.getEventId();
            log.info("HMS bootstrap starting. Primary notification id={} (live replay resumes here)",
                     resumeFrom);

            int nDb = 0, nTable = 0, nPart = 0, nAcid = 0, nFiltered = 0;

            for (String dbName : src.getAllDatabases()) {
                // Filter on the /db namespace, consistent with FilteringEventSinks
                if (!pathFilter.shouldReplicate("/" + dbName)) { nFiltered++; continue; }

                Database db = src.getDatabase(dbName);
                rewriteDb(db);
                try {
                    dst.createDatabase(db);
                    nDb++;
                } catch (Exception e) {
                    if (!isAlreadyExists(e)) throw e;
                }

                for (String tableName : src.getAllTables(dbName)) {
                    if (!pathFilter.shouldReplicate("/" + dbName + "/" + tableName)) {
                        nFiltered++; continue;
                    }
                    Table t = src.getTable(dbName, tableName);

                    if (isAcid(t)) {
                        log.info("Skipping ACID table {}.{} (project-wide ACID exclusion)",
                                 dbName, tableName);
                        nAcid++;
                        continue;
                    }

                    rewriteTable(t);
                    try {
                        dst.createTable(t);
                        nTable++;
                    } catch (Exception e) {
                        if (!isAlreadyExists(e)) throw e;
                    }

                    if (t.getPartitionKeys() == null || t.getPartitionKeys().isEmpty()) continue;

                    // Batch partitions through: list from source in pages,
                    // rewrite, add_partitions(ifNotExists=true).
                    List<Partition> page;
                    java.util.List<String> partNames =
                            src.listPartitionNames(dbName, tableName, (short) -1);
                    for (int i = 0; i < partNames.size(); i += PARTITION_BATCH) {
                        List<String> slice = partNames.subList(
                                i, Math.min(i + PARTITION_BATCH, partNames.size()));
                        page = src.getPartitionsByNames(dbName, tableName, slice);
                        List<Partition> rewritten = new ArrayList<>(page.size());
                        for (Partition p : page) {
                            rewritePartition(p);
                            rewritten.add(p);
                        }
                        if (!rewritten.isEmpty()) {
                            dst.add_partitions(rewritten, /*ifNotExists*/ true, /*needResult*/ false);
                            nPart += rewritten.size();
                        }
                    }
                    log.info("Bootstrapped {}.{} ({} partitions)", dbName, tableName,
                             partNames.size());
                }
            }

            Result r = new Result(resumeFrom, nDb, nTable, nPart, nAcid, nFiltered);
            log.info("HMS bootstrap complete: {}", r);
            return r;
        } finally {
            try { src.close(); } catch (Exception ignored) {}
            try { dst.close(); } catch (Exception ignored) {}
        }
    }

    // ── helpers ────────────────────────────────────────────────────────────

    private IMetaStoreClient client(String uri) throws Exception {
        HiveConf conf = new HiveConf();
        conf.setVar(HiveConf.ConfVars.METASTOREURIS, uri);
        return new HiveMetaStoreClient(conf);
    }

    /** Hive 3 managed transactional detection via table properties. */
    private static boolean isAcid(Table t) {
        if (t.getParameters() == null) return false;
        String v = t.getParameters().get("transactional");
        return v != null && v.equalsIgnoreCase("true");
    }

    private static boolean isAlreadyExists(Exception e) {
        return e.getClass().getName().endsWith("AlreadyExistsException");
    }

    private void rewriteDb(Database db) {
        if (db.isSetLocationUri()) db.setLocationUri(rw(db.getLocationUri()));
        rewriteManagedLocationReflectively(db);
    }

    /**
     * managedLocationUri exists only in Hive 4+; Hive 3.1.3 (our compile-time
     * dependency) has no such field. Rewrite it reflectively so the same
     * binary works on both — absent on Hive 3 is a silent no-op.
     */
    private void rewriteManagedLocationReflectively(Database db) {
        try {
            java.lang.reflect.Method isSet = db.getClass().getMethod("isSetManagedLocationUri");
            if ((Boolean) isSet.invoke(db)) {
                java.lang.reflect.Method get = db.getClass().getMethod("getManagedLocationUri");
                String uri = (String) get.invoke(db);
                if (uri != null) {
                    java.lang.reflect.Method set = db.getClass().getMethod(
                            "setManagedLocationUri", String.class);
                    set.invoke(db, rw(uri));
                }
            }
        } catch (NoSuchMethodException ignored) {
            // Hive 3 — no managed location concept
        } catch (ReflectiveOperationException e) {
            org.slf4j.LoggerFactory.getLogger(HmsBootstrapper.class)
                    .warn("Failed to rewrite managedLocationUri for database {}", db.getName(), e);
        }
    }

    private void rewriteTable(Table t) {
        if (t.getSd() != null && t.getSd().isSetLocation()) {
            t.getSd().setLocation(rw(t.getSd().getLocation()));
        }
    }

    private void rewritePartition(Partition p) {
        if (p.getSd() != null && p.getSd().isSetLocation()) {
            p.getSd().setLocation(rw(p.getSd().getLocation()));
        }
    }

    private String rw(String path) {
        return locationRewrite.rewriteLocation(path);
    }

    /**
     * One-shot CLI entry point:
     * <pre>
     * java -cp artio-dr-daemon.jar com.xogtatech.artio.dr.catchup.HmsBootstrapper \
     *     thrift://primary-hms:9083 thrift://dr-hms:9083 \
     *     hdfs://primary-nn:8020 hdfs://dr-nn:8020 \
     *     [includeGlob,includeGlob] [excludeGlob,excludeGlob]
     * </pre>
     * On completion prints the notification id to reset the HMS watermark to
     * (via the daemon admin endpoint) before restarting live replay.
     *
     * <p>Run this with the same Kerberos identity as the daemon
     * ({@code kinit -kt} first, or wrap with the daemon's keytab login).
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: HmsBootstrapper <srcHmsUri> <dstHmsUri> " +
                    "<srcFsPrefix|RELATIVE[:auth1,auth2]> <dstFsPrefix|-> " +
                    "[includeGlobs] [excludeGlobs]");
            System.err.println("  RELATIVE mode strips hdfs://<authority> from locations " +
                    "(optionally only the listed authorities): pass RELATIVE or " +
                    "RELATIVE:cluster-a,nameservice1 as arg 3 and '-' as arg 4.");
            System.exit(2);
        }
        PathFilter filter = PathFilter.of(
                args.length > 4 ? java.util.Arrays.asList(args[4].split(",")) : null,
                args.length > 5 ? java.util.Arrays.asList(args[5].split(",")) : null);

        com.xogtatech.artio.dr.sink.LocationRewrite rewrite;
        if (args[2].toUpperCase().startsWith("RELATIVE")) {
            java.util.List<String> strip = args[2].contains(":")
                    ? java.util.Arrays.asList(args[2].substring(args[2].indexOf(':') + 1).split(","))
                    : java.util.Collections.emptyList();
            rewrite = com.xogtatech.artio.dr.sink.LocationRewrite.relative(strip);
        } else {
            rewrite = com.xogtatech.artio.dr.sink.LocationRewrite.prefix(args[2], args[3]);
        }

        Result r = new HmsBootstrapper(args[0], args[1], rewrite, filter).run();
        System.out.println(r);
        System.out.println();
        System.out.println("NEXT STEP: reset the daemon's HMS watermark to eventId=" +
                r.resumeFromEventId + " and restart HMS replication. Events after that id " +
                "will be replayed by the live stream; overlaps with the bootstrap are " +
                "idempotent.");
    }
}
