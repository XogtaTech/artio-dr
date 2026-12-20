// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.acceptance;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.HiveMetaStore;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.security.HadoopThriftAuthBridge;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * A kerberized Hive 3.1 metastore for the CDP-floor acceptance run: Hive
 * 3.1.3's own {@link HiveMetaStore#startMetaStore} in secure mode (SASL with
 * the keytab and principal below, its delegation-token manager, the binary
 * Thrift transport), with a DbNotificationListener writing the notification
 * log and a warehouse on the kerberized HDFS. Same arguments and markers as
 * the Hive 4 server (KerberizedHmsServer), so the fixture drives either.
 */
public final class KerberizedHms3Server {
    private KerberizedHms3Server() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 7) {
            System.err.println("usage: KerberizedHms3Server <realm> <keytab> <port> <derbyDir> <namenodeUri> <warehouseDir> <qop>");
            System.exit(2);
        }
        String realm = args[0];
        String keytab = args[1];
        int port = Integer.parseInt(args[2]);
        String derbyDir = args[3];
        String namenodeUri = args[4];
        String warehouseDir = args[5];
        String qop = args[6];
        String hivePrincipal = "hive/localhost@" + realm;
        String hdfsPrincipal = "hdfs/localhost@" + realm;

        Configuration conf = MetastoreConf.newMetastoreConf();
        MetastoreConf.setBoolVar(conf, ConfVars.USE_THRIFT_SASL, true);
        MetastoreConf.setVar(conf, ConfVars.KERBEROS_PRINCIPAL, hivePrincipal);
        MetastoreConf.setVar(conf, ConfVars.KERBEROS_KEYTAB_FILE, keytab);
        conf.set("hadoop.security.authentication", "kerberos");
        conf.set("fs.defaultFS", namenodeUri);
        conf.set("dfs.namenode.kerberos.principal", hdfsPrincipal);
        conf.set("dfs.datanode.kerberos.principal", hdfsPrincipal);
        conf.set("hadoop.rpc.protection", qop);
        MetastoreConf.setVar(conf, ConfVars.CONNECT_URL_KEY, "jdbc:derby:" + derbyDir + ";create=true");
        MetastoreConf.setBoolVar(conf, ConfVars.AUTO_CREATE_ALL, true);
        MetastoreConf.setBoolVar(conf, ConfVars.SCHEMA_VERIFICATION, false);
        MetastoreConf.setVar(conf, ConfVars.WAREHOUSE, warehouseDir);
        MetastoreConf.setVar(conf, ConfVars.TRANSACTIONAL_EVENT_LISTENERS,
                "org.apache.hive.hcatalog.listener.DbNotificationListener");
        MetastoreConf.setBoolVar(conf, ConfVars.EVENT_DB_NOTIFICATION_API_AUTH, false);
        // The defaults name classes in Hive's query engine (hive-exec), which
        // a standalone metastore does not carry: the partition expression
        // proxy and the replication dump cleaner among the background tasks.
        MetastoreConf.setVar(conf, ConfVars.EXPRESSION_PROXY_CLASS,
                "org.apache.hadoop.hive.metastore.DefaultPartitionExpressionProxy");
        MetastoreConf.setVar(conf, ConfVars.TASK_THREADS_ALWAYS,
                "org.apache.hadoop.hive.metastore.events.EventCleanerTask");

        ensureNotificationSequence(derbyDir);

        UserGroupInformation.setConfiguration(conf);
        UserGroupInformation.loginUserFromKeytab(hivePrincipal, keytab);

        Thread server = new Thread(() -> {
            try {
                HiveMetaStore.startMetaStore(port, HadoopThriftAuthBridge.getBridge(), conf);
                System.err.println("[hms3] startMetaStore returned");
            } catch (Throwable t) {
                System.err.println("[hms3] metastore crashed:");
                t.printStackTrace();
                Runtime.getRuntime().halt(1);
            }
        }, "metastore-server");
        server.setDaemon(true);
        server.start();
        waitForPort(port);

        // Through the authenticated Thrift path, as the fixture's clients go.
        Configuration clientConf = new Configuration(conf);
        MetastoreConf.setVar(clientConf, ConfVars.THRIFT_URIS, "thrift://localhost:" + port);
        IMetaStoreClient client = new HiveMetaStoreClient(clientConf);
        try {
            Database database = new Database();
            database.setName("sales");
            database.setDescription("acceptance event source");
            database.setLocationUri(warehouseDir + "/sales.db");
            client.createDatabase(database);
            try {
                String owner = UserGroupInformation.getCurrentUser().getShortUserName();
                System.out.println("HMS_DELEGATION_TOKEN=" + client.getDelegationToken(owner, owner) + ";");
            } catch (Exception e) {
                System.out.println("HMS_DELEGATION_TOKEN_ERROR=" + e);
            }
        } finally {
            client.close();
        }
        System.out.println("HMS: Hive " + org.apache.hive.common.util.HiveVersionInfo.getVersion()
                + " metastore on Hadoop " + org.apache.hadoop.util.VersionInfo.getVersion()
                + ", Java " + System.getProperty("java.version"));
        System.out.println("HMS_READY");
        System.out.flush();
        new CountDownLatch(1).await(); // the fixture kills this process
    }

    /**
     * Creates and seeds NOTIFICATION_SEQUENCE before the metastore starts:
     * auto-created schemas lack it, and the notification listener locks it
     * with direct SQL (see KerberizedHmsServer).
     */
    private static void ensureNotificationSequence(String derbyDir) throws SQLException {
        try (Connection db = DriverManager.getConnection("jdbc:derby:" + derbyDir + ";create=true");
                Statement statement = db.createStatement()) {
            try {
                statement.executeUpdate("CREATE TABLE \"NOTIFICATION_SEQUENCE\" (" // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string -- test fixture only; constant DDL for the embedded metastore database, no input
                        + "\"NNI_ID\" BIGINT NOT NULL, \"NEXT_EVENT_ID\" BIGINT NOT NULL, "
                        + "PRIMARY KEY (\"NNI_ID\"))");
            } catch (SQLException e) {
                if (!"X0Y32".equals(e.getSQLState())) {
                    throw e;
                }
            }
            try (ResultSet rows = statement.executeQuery("SELECT COUNT(*) FROM \"NOTIFICATION_SEQUENCE\"")) { // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string -- test fixture only; constant DDL for the embedded metastore database, no input
                rows.next();
                if (rows.getInt(1) == 0) {
                    statement.executeUpdate("INSERT INTO \"NOTIFICATION_SEQUENCE\" " // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string -- test fixture only; constant DDL for the embedded metastore database, no input
                            + "(\"NNI_ID\", \"NEXT_EVENT_ID\") VALUES (1, 1)");
                }
            }
        }
    }

    private static void waitForPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 120_000;
        while (System.currentTimeMillis() < deadline) {
            try (Socket socket = new Socket()) { // nosemgrep: java.lang.security.audit.crypto.unencrypted-socket.unencrypted-socket -- test fixture only; a localhost port probe or wire-dump proxy inside the acceptance container
                socket.connect(new InetSocketAddress("localhost", port), 500);
                return;
            } catch (Exception connectFailed) {
                Thread.sleep(250);
            }
        }
        System.err.println("HMS server never opened port " + port);
        System.exit(1);
    }
}
