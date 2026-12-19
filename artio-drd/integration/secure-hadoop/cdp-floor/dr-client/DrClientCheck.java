// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.acceptance;

import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.hms.HmsClient;
import com.xogtatech.artio.dr.sink.HmsMetadataSink;
import com.xogtatech.artio.dr.sink.LocationRewrite;
import com.xogtatech.artio.dr.sink.ThriftHmsReplayer;
import com.xogtatech.artio.dr.stream.HmsEventStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSInotifyEventInputStream;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.inotify.Event;
import org.apache.hadoop.hdfs.inotify.EventBatch;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.security.UserGroupInformation;

import java.io.ByteArrayOutputStream;
import java.io.FileWriter;
import java.io.InputStream;
import java.io.Writer;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Artio DR's Java clients against an older secure cluster: the daemon JAR's
 * Hadoop client (inotify, an encryption-zone write and read through KMS,
 * a copy between zones keyed differently) and its Hive metastore client
 * (SASL/GSSAPI, the notification log, and the HMS sink replaying a database
 * and a table onto HDFS), at the cluster's RPC and data-transfer protection.
 *
 * <p>Configuration reaches the clients the way it reaches the daemon: as
 * core-site.xml, hdfs-site.xml and hive-site.xml on the classpath (written
 * here into the first classpath entry).
 *
 * <p>Args: namenode host:port, KMS URL, keytab, realm, metastore host:port,
 * hadoop.rpc.protection, dfs.data.transfer.protection.
 */
public final class DrClientCheck {
    public static void main(String[] a) throws Exception {
        String namenode = a[0];
        String kmsUrl = a[1];
        String keytab = a[2];
        String realm = a[3];
        String hms = a[4];
        String qop = a[5];
        String dataQop = a[6];
        String confDir = System.getProperty("java.class.path").split(":")[0];
        String nn = "hdfs://" + namenode;

        Map<String, String> core = new HashMap<>();
        core.put("fs.defaultFS", nn);
        core.put("hadoop.security.authentication", "kerberos");
        core.put("hadoop.rpc.protection", qop);
        core.put("hadoop.security.key.provider.path",
                "kms://" + kmsUrl.replace("://", "@"));
        Map<String, String> hdfs = new HashMap<>();
        hdfs.put("dfs.namenode.kerberos.principal", "hdfs/localhost@" + realm);
        hdfs.put("dfs.datanode.kerberos.principal", "hdfs/localhost@" + realm);
        hdfs.put("dfs.data.transfer.protection", dataQop);
        hdfs.put("dfs.block.access.token.enable", "true");
        Map<String, String> hive = new HashMap<>();
        hive.put("hive.metastore.sasl.enabled", "true");
        hive.put("hive.metastore.kerberos.principal", "hive/localhost@" + realm);
        write(confDir + "/core-site.xml", core);
        write(confDir + "/hdfs-site.xml", hdfs);
        write(confDir + "/hive-site.xml", hive);

        Configuration conf = new Configuration();
        conf.addResource("hdfs-site.xml");
        UserGroupInformation.setConfiguration(conf);
        UserGroupInformation.loginUserFromKeytab("hdfs/localhost@" + realm, keytab);
        System.out.println("client: Hadoop " + org.apache.hadoop.util.VersionInfo.getVersion()
                + ", Java " + System.getProperty("java.version") + ", rpc=" + qop + " data=" + dataQop);

        try (DistributedFileSystem fs = (DistributedFileSystem) org.apache.hadoop.fs.FileSystem.get(URI.create(nn), conf)) {
            HdfsAdmin admin = new HdfsAdmin(URI.create(nn), conf);
            DFSInotifyEventInputStream events = admin.getInotifyEventStream();

            // Encryption zone write and read through KMS.
            Path file = new Path("/ez/dr-java-client");
            byte[] payload = "artio-dr java client payload\n".getBytes(StandardCharsets.UTF_8);
            try (FSDataOutputStream out = fs.create(file, true)) {
                out.write(payload);
            }
            byte[] back = readAll(fs.open(file));
            check(Arrays.equals(payload, back), "decrypted read matches the write");
            byte[] raw = readAll(fs.open(new Path("/.reserved/raw" + file)));
            check(raw.length == payload.length && !Arrays.equals(payload, raw), "raw bytes are ciphertext");
            String key = fs.getClient().getLocatedBlocks(file.toString(), 0).getFileEncryptionInfo().getKeyName();
            check("dr-key".equals(key), "file is under the DR zone's key (" + key + ")");
            System.out.println("HDFS_EZ=PASS wrote and read " + payload.length + " bytes in /ez under " + key);

            // A copy from one zone into another keyed differently.
            Path target = new Path("/ez/dr-java-from-primary");
            check(FileUtil.copy(fs, new Path("/ez-primary/source-payload"), fs, target, false, conf),
                    "cross-zone copy");
            String copied = new String(readAll(fs.open(target)), StandardCharsets.UTF_8);
            check(copied.startsWith("artio-dr key-disjoint payload"), "cross-zone copy content");
            System.out.println("HDFS_KEY_DISJOINT=PASS primary-key zone -> dr-key zone, decrypted and re-encrypted");

            // inotify: the CREATE and CLOSE of the file written above.
            boolean create = false, close = false;
            long deadline = System.currentTimeMillis() + 30_000;
            long txid = -1;
            while (!(create && close) && System.currentTimeMillis() < deadline) {
                EventBatch batch = events.poll(1, TimeUnit.SECONDS);
                if (batch == null) continue;
                txid = batch.getTxid();
                for (Event e : batch.getEvents()) {
                    if (e instanceof Event.CreateEvent && ((Event.CreateEvent) e).getPath().equals(file.toString())) create = true;
                    if (e instanceof Event.CloseEvent && ((Event.CloseEvent) e).getPath().equals(file.toString())) close = true;
                }
            }
            check(create && close, "inotify CREATE and CLOSE for " + file);
            System.out.println("HDFS_INOTIFY=PASS CREATE and CLOSE of " + file + " up to txid " + txid);
        }

        // The metastore: DR's client over SASL, the notification log, and the
        // HMS sink replaying a database and table, located on HDFS.
        String uri = "thrift://" + hms;
        String src = nn + "/warehouse";
        String dst = nn + "/dr-warehouse";
        try (HmsClient client = HmsClient.connect(uri)) {
            long start = client.getCurrentNotificationEventId().getEventId();
            client.createDatabase(new Database("orders_src", "source", src + "/orders_src.db", new HashMap<>()));
            Table t = new Table();
            t.setDbName("orders_src");
            t.setTableName("lines");
            t.setOwner("hive");
            t.setTableType("EXTERNAL_TABLE");
            t.setParameters(new HashMap<>(java.util.Collections.singletonMap("EXTERNAL", "TRUE")));
            StorageDescriptor sd = new StorageDescriptor();
            sd.setCols(new ArrayList<>(Arrays.asList(new FieldSchema("id", "bigint", null),
                    new FieldSchema("amt", "decimal(18,4)", null))));
            sd.setLocation(src + "/orders_src.db/lines");
            sd.setInputFormat("org.apache.hadoop.mapred.TextInputFormat");
            sd.setOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
            sd.setSerdeInfo(new SerDeInfo("s", "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", new HashMap<>()));
            sd.setBucketCols(new ArrayList<>());
            sd.setSortCols(new ArrayList<>());
            sd.setParameters(new HashMap<>());
            t.setSd(sd);
            t.setPartitionKeys(new ArrayList<>());
            client.createTable(t);
            List<NotificationEvent> raw = client.getNextNotification(start, 100).getEvents();
            List<HmsEvent> replay = new ArrayList<>();
            List<String> kinds = new ArrayList<>();
            for (NotificationEvent ne : raw) {
                if (!ne.getDbName().equalsIgnoreCase("orders_src")) continue;
                HmsEvent e = HmsEventStream.translate(ne);
                check(e.getMessageBody().startsWith("{"), ne.getEventType() + " body decoded");
                kinds.add(ne.getEventType());
                replay.add(e);
            }
            check(kinds.equals(Arrays.asList("CREATE_DATABASE", "CREATE_TABLE")), "event kinds " + kinds);
            System.out.println("HMS_READ=PASS " + kinds + " over SASL (" + qop + "), format "
                    + raw.get(raw.size() - 1).getMessageFormat());

            // Replays into the same metastore, rewritten under /dr-warehouse:
            // the metastore creates the replica's directories on HDFS.
            LocationRewrite rw = LocationRewrite.prefix(src, dst);
            HmsMetadataSink sink = new HmsMetadataSink("cdp-floor", uri, rw, new ThriftHmsReplayer(uri, rw));
            try {
                client.dropTable("orders_src", "lines", false, true);
                client.dropDatabase("orders_src", false, true, false);
                for (HmsEvent e : replay) sink.replay(e, new ArrayList<>());
                Table replica = client.getTable("orders_src", "lines");
                check(replica.getSd().getLocation().equals(dst + "/orders_src.db/lines"), "replica location "
                        + replica.getSd().getLocation());
                check(replica.getSd().getCols().equals(sd.getCols()), "replica columns");
            } finally {
                sink.close();
            }
            try (DistributedFileSystem fs = (DistributedFileSystem) org.apache.hadoop.fs.FileSystem.newInstance(URI.create(nn), conf)) {
                check(fs.exists(new Path("/dr-warehouse/orders_src.db")), "replica database directory on HDFS");
            }
            System.out.println("HMS_REPLAY=PASS CREATE_DATABASE and CREATE_TABLE replayed, located under " + dst);
        }
        System.out.println("DR_JAVA_CLIENT=PASS");
    }

    static void write(String path, Map<String, String> props) throws Exception {
        try (Writer w = new FileWriter(path)) {
            w.write("<configuration>\n");
            for (Map.Entry<String, String> e : props.entrySet()) {
                w.write("  <property><name>" + e.getKey() + "</name><value>" + e.getValue() + "</value></property>\n");
            }
            w.write("</configuration>\n");
        }
    }

    static byte[] readAll(InputStream in) throws Exception {
        try (InputStream s = in; ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            s.transferTo(out);
            return out.toByteArray();
        }
    }

    static void check(boolean ok, String what) {
        if (!ok) throw new AssertionError(what);
    }
}
