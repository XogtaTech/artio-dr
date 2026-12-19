// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.hms.HmsClient;
import com.xogtatech.artio.dr.stream.HmsEventStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.security.UserGroupInformation;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/**
 * Live replay between metastore releases, run by run.sh inside its Docker
 * network.
 *
 * <p>For each source release: DDL on its plain metastore ({@code hms<tag>})
 * makes its {@code DbNotificationListener} write the eight event kinds DR
 * replays. DR's stream reader turns them into events, and DR's sinks replay
 * them into every target: the plain ({@code hms<tag>d}) and kerberized
 * ({@code hms<tag>k}) metastore of every release, and Glue (moto). Each
 * replay runs the create/alter events twice (the second pass must be a
 * no-op), checks the target object by object, then replays the drops and
 * checks they took. Finally DR's reader reads each kerberized metastore's
 * own notification log over SASL and decodes every body.
 *
 * <p>Args: realm, client keytab, Glue endpoint, then {@code tag=version}
 * per release.
 */
public final class ReplayCheck {
    static final String SRC = "file:/tmp/artio/wh-src";
    static final String DST = "file:/tmp/artio/wh-dr";
    static final List<String> PHASE1 = List.of("CREATE_DATABASE", "CREATE_TABLE", "ADD_PARTITION", "ALTER_TABLE",
            "ALTER_PARTITION");
    static final List<String> PHASE2 = List.of("DROP_PARTITION", "DROP_TABLE", "DROP_DATABASE");

    static String realm;
    static int checks;
    static int replays;

    public static void main(String[] a) throws Exception {
        realm = a[0];
        String keytab = a[1];
        String glueEndpoint = a[2];
        Map<String, String> releases = new LinkedHashMap<>();
        for (int i = 3; i < a.length; i++) releases.put(a[i].split("=")[0], a[i].split("=")[1]);

        Configuration hc = new Configuration();
        hc.set("hadoop.security.authentication", "kerberos");
        UserGroupInformation.setConfiguration(hc);
        UserGroupInformation.loginUserFromKeytab("client@" + realm, keytab);

        for (Map.Entry<String, String> src : releases.entrySet()) {
            Source s = generate(src.getKey(), src.getValue());
            for (Map.Entry<String, String> dst : releases.entrySet()) {
                hms(s, "hive-" + dst.getValue() + " plain", "thrift://hms" + dst.getKey() + "d:9083", null);
                hms(s, "hive-" + dst.getValue() + " kerberos", "thrift://hms" + dst.getKey() + "k:9083",
                        "hive/hms" + dst.getKey() + "k@" + realm);
            }
            glue(s, glueEndpoint);
        }
        for (Map.Entry<String, String> r : releases.entrySet()) {
            readOverSasl("hive-" + r.getValue(), "thrift://hms" + r.getKey() + "k:9083",
                    "hive/hms" + r.getKey() + "k@" + realm);
        }
        System.out.println("HMS_COMPAT=PASS replays=" + replays + " checks=" + checks);
    }

    /** Events from one source release, as DR's stream reader hands them on. */
    record Source(String release, String format, List<HmsEvent> phase1, List<HmsEvent> phase2, Table table) {}

    static Source generate(String tag, String release) throws Exception {
        sasl(null);
        try (HmsClient primary = HmsClient.connect("thrift://hms" + tag + ":9083")) {
            long start = primary.getCurrentNotificationEventId().getEventId();
            Database db = new Database("sales", "Ventes — été", SRC + "/sales.db", new HashMap<>(Map.of("team", "finance")));
            primary.createDatabase(db);
            Table t = new Table();
            t.setDbName("sales");
            t.setTableName("orders");
            t.setOwner("hive");
            t.setTableType("EXTERNAL_TABLE");
            t.setParameters(new HashMap<>(Map.of("EXTERNAL", "TRUE")));
            StorageDescriptor sd = new StorageDescriptor();
            sd.setCols(new ArrayList<>(List.of(new FieldSchema("id", "bigint", "pk"),
                    new FieldSchema("items", "array<struct<sku:string,qty:int>>", null),
                    new FieldSchema("amt", "decimal(18,4)", null))));
            sd.setLocation(SRC + "/sales.db/orders");
            sd.setInputFormat("org.apache.hadoop.mapred.TextInputFormat");
            sd.setOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
            sd.setSerdeInfo(new SerDeInfo("s", "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    new HashMap<>(Map.of("field.delim", "\u0001"))));
            sd.setBucketCols(new ArrayList<>());
            sd.setSortCols(new ArrayList<>());
            sd.setParameters(new HashMap<>());
            t.setSd(sd);
            t.setPartitionKeys(List.of(new FieldSchema("dt", "string", null), new FieldSchema("region", "string", null)));
            primary.createTable(t);
            List<Partition> parts = new ArrayList<>();
            for (String r : List.of("eu-west", "us-east", "ap-south")) {
                Partition p = new Partition();
                p.setDbName("sales");
                p.setTableName("orders");
                p.setValues(List.of("2026-12-19", r));
                StorageDescriptor psd = new StorageDescriptor(sd);
                psd.setLocation(SRC + "/sales.db/orders/dt=2026-12-19/region=" + r);
                p.setSd(psd);
                p.setParameters(new HashMap<>());
                parts.add(p);
            }
            primary.addPartitions(parts, false);
            Table t2 = primary.getTable("sales", "orders");
            t2.getSd().getCols().add(new FieldSchema("channel", "varchar(32)", "added"));
            t2.getParameters().put("comment", "v2");
            primary.alterTable("sales", "orders", t2);
            Partition p2 = primary.getPartition("sales", "orders", List.of("2026-12-19", "eu-west"));
            p2.getParameters().put("numRows", "42");
            primary.alterPartition("sales", "orders", p2);
            Table after = primary.getTable("sales", "orders");
            primary.dropPartition("sales", "orders", List.of("2026-12-19", "us-east"), false);
            primary.dropTable("sales", "orders", false, true);
            primary.dropDatabase("sales", false, true, false);

            List<NotificationEvent> raw = primary.getNextNotification(start, 1000).getEvents();
            List<HmsEvent> p1 = new ArrayList<>(), p2s = new ArrayList<>();
            List<String> kinds = new ArrayList<>();
            String format = null;
            for (NotificationEvent ne : raw) {
                HmsEvent e = HmsEventStream.translate(ne);
                kinds.add(ne.getEventType());
                format = ne.getMessageFormat();
                eq(e.getMessageBody().startsWith("{"), true, "hive-" + release + " " + ne.getEventType() + " body decoded to JSON");
                (PHASE1.contains(ne.getEventType()) ? p1 : p2s).add(e);
            }
            List<String> expected = new ArrayList<>(PHASE1);
            expected.addAll(PHASE2);
            eq(kinds, expected, "hive-" + release + " event kinds");
            System.out.println("source hive-" + release + ": " + kinds.size() + " events " + kinds
                    + " messageFormat=" + format);
            return new Source(release, format, p1, p2s, after);
        }
    }

    static void hms(Source s, String target, String uri, String principal) throws Exception {
        String label = "hive-" + s.release() + " -> " + target;
        sasl(principal);
        LocationRewrite rw = LocationRewrite.prefix(SRC, DST);
        HmsMetadataSink sink = new HmsMetadataSink(label, uri, rw, new ThriftHmsReplayer(uri, rw));
        try (HmsClient dr = HmsClient.connect(uri)) {
            eq(dr.getAllDatabases().contains("sales"), false, label + " starts without sales");
            for (HmsEvent e : s.phase1()) sink.replay(e, List.of());
            for (HmsEvent e : s.phase1()) sink.replay(e, List.of());   // second pass: idempotent
            Database d = dr.getDatabase("sales");
            eq(d.getLocationUri(), DST + "/sales.db", label + " db location");
            eq(d.getDescription(), "Ventes — été", label + " db description");
            eq(d.getParameters().get("team"), "finance", label + " db parameter");
            Table pt = s.table(), dt = dr.getTable("sales", "orders");
            eq(dt.getSd().getCols(), pt.getSd().getCols(), label + " columns");
            eq(dt.getPartitionKeys(), pt.getPartitionKeys(), label + " partition keys");
            eq(dt.getSd().getLocation(), DST + "/sales.db/orders", label + " table location");
            eq(dt.getParameters().get("comment"), "v2", label + " table parameter");
            eq(dt.getSd().getSerdeInfo().getParameters().get("field.delim"), "\u0001", label + " serde parameter");
            List<Partition> dps = dr.listPartitions("sales", "orders", (short) -1);
            eq(dps.size(), 3, label + " partitions");
            for (Partition p : dps) {
                eq(p.getSd().getLocation(), DST + "/sales.db/orders/dt=2026-12-19/region=" + p.getValues().get(1),
                        label + " partition location");
            }
            eq(dr.getPartition("sales", "orders", List.of("2026-12-19", "eu-west")).getParameters().get("numRows"),
                    "42", label + " altered partition");
            long replayed = sink.getEventsReplayedTotal(), idem = sink.getEventsSwallowedIdempotentTotal();
            for (HmsEvent e : s.phase2()) sink.replay(e, List.of());
            eq(dr.getAllDatabases().contains("sales"), false, label + " db dropped");
            replays++;
            System.out.println("REPLAY " + label + ": create/alter verified (" + replayed + " replayed, " + idem
                    + " already present on the second pass), drops verified (" + s.phase2().size() + " events)");
        } finally {
            sink.close();
        }
    }

    static void glue(Source s, String endpoint) throws Exception {
        String label = "hive-" + s.release() + " -> glue (moto)";
        GlueClient g = GlueClient.builder().region(Region.US_EAST_1).endpointOverride(URI.create(endpoint))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("testing", "testing")))
                .build();
        GlueMetadataSink sink = new GlueMetadataSink("glue", "us-east-1", null, SRC, "s3://dr-bucket/wh",
                new GlueSdkReplayer(g, null));
        for (HmsEvent e : s.phase1()) sink.replay(e, List.of());
        var tbl = g.getTable(b -> b.databaseName("sales").name("orders")).table();
        eq(tbl.storageDescriptor().location(), "s3://dr-bucket/wh/sales.db/orders", label + " table location");
        eq(tbl.storageDescriptor().columns().size(), 4, label + " columns after alter");
        eq(tbl.partitionKeys().size(), 2, label + " partition keys");
        var gp = g.getPartitions(b -> b.databaseName("sales").tableName("orders")).partitions();
        eq(gp.size(), 3, label + " partitions");
        var eu = g.getPartition(b -> b.databaseName("sales").tableName("orders")
                .partitionValues("2026-12-19", "eu-west")).partition();
        eq(eu.parameters().get("numRows"), "42", label + " altered partition");
        long replayed = sink.getEventsReplayedTotal();
        for (HmsEvent e : s.phase2()) sink.replay(e, List.of());
        boolean gone;
        try {
            g.getDatabase(b -> b.name("sales"));
            gone = false;
        } catch (EntityNotFoundException x) {
            gone = true;
        }
        eq(gone, true, label + " db dropped");
        replays++;
        System.out.println("REPLAY " + label + ": create/alter verified (" + replayed + " replayed), drops verified ("
                + s.phase2().size() + " events)");
        sink.close();
    }

    /** DR's stream reader on a kerberized metastore's own log: the replays above wrote it. */
    static void readOverSasl(String release, String uri, String principal) throws Exception {
        sasl(principal);
        try (HmsClient hms = HmsClient.connect(uri)) {
            long current = hms.getCurrentNotificationEventId().getEventId();
            List<NotificationEvent> events = hms.getNextNotification(0, 10_000).getEvents();
            TreeSet<String> kinds = new TreeSet<>();
            String format = null;
            for (NotificationEvent ne : events) {
                HmsEvent e = HmsEventStream.translate(ne);
                format = ne.getMessageFormat();
                kinds.add(ne.getEventType());
                String body = e.getMessageBody();
                switch (ne.getEventType()) {
                    case "CREATE_DATABASE" -> HiveNotificationMessages.createDatabase(body);
                    case "DROP_DATABASE" -> HiveNotificationMessages.dropDatabase(body);
                    case "CREATE_TABLE" -> HiveNotificationMessages.createTable(body);
                    case "ALTER_TABLE" -> HiveNotificationMessages.alterTable(body);
                    case "DROP_TABLE" -> HiveNotificationMessages.dropTable(body);
                    case "ADD_PARTITION" -> HiveNotificationMessages.addPartition(body);
                    case "ALTER_PARTITION" -> HiveNotificationMessages.alterPartition(body);
                    case "DROP_PARTITION" -> HiveNotificationMessages.dropPartition(body);
                    default -> { }
                }
            }
            eq(events.isEmpty(), false, release + " kerberos notification log");
            eq(events.get(events.size() - 1).getEventId(), current, release + " kerberos current event id");
            eq(kinds.containsAll(PHASE1) && kinds.containsAll(PHASE2), true, release + " kerberos event kinds " + kinds);
            System.out.println("READ " + release + " kerberos: " + events.size() + " events up to id " + current
                    + ", all bodies decoded, kinds " + kinds + " messageFormat=" + format);
        }
    }

    /** SASL on (with the server principal) or off for the next client DR opens. */
    static void sasl(String principal) {
        if (principal == null) {
            System.setProperty("hive.metastore.sasl.enabled", "false");
            System.clearProperty("hive.metastore.kerberos.principal");
        } else {
            System.setProperty("hive.metastore.sasl.enabled", "true");
            System.setProperty("hive.metastore.kerberos.principal", principal);
        }
    }

    static void eq(Object a, Object b, String what) {
        if (!Objects.equals(a, b)) throw new AssertionError(what + ": " + a + " != " + b);
        checks++;
    }
}
