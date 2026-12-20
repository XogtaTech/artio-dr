/*
 * Copyright 2026 Xogta Technologies Limited
 *
 * main() follows the secure-mode start-up sequence of
 * org.apache.hadoop.hive.metastore.HiveMetaStore.startBinaryMetastore in
 * Apache Hive 4.2.1 (standalone-metastore), Copyright 2008-2026 The Apache
 * Software Foundation, licensed under the Apache License, Version 2.0
 * (http://www.apache.org/licenses/LICENSE-2.0; a copy is in
 * licenses/Apache-2.0.txt at the repository root).
 *
 * Changes from that sequence: the SASL bridge is obtained through
 * HadoopThriftAuthBridge.getBridge(); the transport factory and processor are
 * wrapped to log each connection, SASL outcome and message; SSL, framed
 * transport, the compact protocol, the non-SASL paths, the HTTP transport,
 * worker-thread limits and connection metrics are omitted; and the metastore
 * schema, a database and a delegation token are set up for the acceptance
 * run. See NOTICE.
 */
package com.xogtatech.artio.acceptance;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.AuthFactory;
import org.apache.hadoop.hive.metastore.HMSHandler;
import org.apache.hadoop.hive.metastore.HMSHandlerProxyFactory;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IHMSHandler;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf.ConfVars;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.hadoop.hive.metastore.security.HadoopThriftAuthBridge;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.thrift.TProcessor;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TProtocolFactory;
import org.apache.thrift.server.TServer;
import org.apache.thrift.server.TServerEventHandler;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportFactory;

/**
 * A kerberized Hive Metastore in a box, for the Go SASL acceptance run.
 *
 * <p>This is HiveMetaStore.startBinaryMetastore's secure-mode path replicated
 * line-for-line — same bridge, same processor, same TThreadPoolServer args —
 * with one difference: every connection boundary announces itself on stderr.
 * A client whose handshake vanishes into an unlogged worker exception is
 * undebuggable; here each accept, SASL-open outcome and processed message is
 * visible.
 */
public final class KerberizedHmsServer {
    private static final AtomicInteger CONNECTIONS = new AtomicInteger();

    /** The secret manager delegation tokens are validated against. */
    private static org.apache.hadoop.hive.metastore.security.MetastoreDelegationTokenManager TOKEN_MANAGER;

    private KerberizedHmsServer() {
    }

    /**
     * Creates NOTIFICATION_SEQUENCE before the metastore starts.
     *
     * <p>METASTORE_AUTO_CREATE_ALL builds the schema lazily, but it can only
     * build what DataNucleus is asked for through JDO. The notification
     * listener acquires its lock with direct SQL — {@code select "NEXT_EVENT_ID"
     * from "NOTIFICATION_SEQUENCE"} — so that one table is never created, and
     * the first get_next_notification retries the lock five times and then
     * throws a MetaException the client only sees as a read timeout. Seeding
     * the row matters as much as the table: the lock query expects exactly one.
     */
    private static void ensureNotificationSequence(String derbyDir) throws SQLException {
        try (Connection db = DriverManager.getConnection("jdbc:derby:" + derbyDir + ";create=true");
                Statement statement = db.createStatement()) {
            try {
                statement.executeUpdate("CREATE TABLE \"NOTIFICATION_SEQUENCE\" (" // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string -- test fixture only; constant DDL for the embedded metastore database, no input
                        + "\"NNI_ID\" BIGINT NOT NULL, "
                        + "\"NEXT_EVENT_ID\" BIGINT NOT NULL, "
                        + "PRIMARY KEY (\"NNI_ID\"))");
                System.err.println("[hms-schema] created NOTIFICATION_SEQUENCE");
            } catch (SQLException e) {
                if (!"X0Y32".equals(e.getSQLState())) { // X0Y32 = already exists
                    throw e;
                }
            }
            try (ResultSet rows = statement.executeQuery( // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string -- test fixture only; constant DDL for the embedded metastore database, no input
                    "SELECT COUNT(*) FROM \"NOTIFICATION_SEQUENCE\"")) {
                rows.next();
                if (rows.getInt(1) == 0) {
                    statement.executeUpdate("INSERT INTO \"NOTIFICATION_SEQUENCE\" " // nosemgrep: java.lang.security.audit.formatted-sql-string.formatted-sql-string -- test fixture only; constant DDL for the embedded metastore database, no input
                            + "(\"NNI_ID\", \"NEXT_EVENT_ID\") VALUES (1, 1)");
                    System.err.println("[hms-schema] seeded NOTIFICATION_SEQUENCE");
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 7) {
            System.err.println("usage: KerberizedHmsServer <realm> <keytab> <port> <derbyDir> <namenodeUri> <warehouseDir> <qop>");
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
        // Drives MetaStoreUtils.getMetaStoreSaslProperties -> the QOP the
        // server proposes during SASL layer negotiation. Whether it ENFORCES
        // that floor against an auth-only client is exactly what the matrix
        // run answers.
        conf.set("hadoop.rpc.protection", qop);

        MetastoreConf.setVar(conf, ConfVars.CONNECT_URL_KEY, "jdbc:derby:" + derbyDir + ";create=true");
        MetastoreConf.setBoolVar(conf, ConfVars.AUTO_CREATE_ALL, true);
        MetastoreConf.setBoolVar(conf, ConfVars.SCHEMA_VERIFICATION, false);
        MetastoreConf.setVar(conf, ConfVars.WAREHOUSE, warehouseDir);
        MetastoreConf.setVar(conf, ConfVars.TRANSACTIONAL_EVENT_LISTENERS,
                "org.apache.hive.hcatalog.listener.DbNotificationListener");

        ensureNotificationSequence(derbyDir);

        UserGroupInformation.setConfiguration(conf);
        UserGroupInformation.loginUserFromKeytab(hivePrincipal, keytab);

        // ── HiveMetaStore.startBinaryMetastore, secure-mode path, instrumented ─
        // AuthFactory builds the SASL server from the keytab and principal
        // above and starts the delegation-token secret manager on it.
        HMSHandler baseHandler = new HMSHandler("new db based metaserver", conf);
        AuthFactory authFactory = new AuthFactory(HadoopThriftAuthBridge.getBridge(), conf, baseHandler);
        HadoopThriftAuthBridge.Server saslServer = authFactory.getSaslServer();
        TOKEN_MANAGER = authFactory.getDelegationTokenManager();
        System.out.println("[hms-init] delegation token secret manager started");

        IHMSHandler handler = HMSHandlerProxyFactory.getProxy(conf, baseHandler, false);
        // AuthFactory.getAuthTransFactory's Kerberos branch (package-private).
        TTransportFactory transportFactory = saslServer.wrapTransportFactoryInClientUGI(
                saslServer.createSaslServerTransportFactory(
                        org.apache.hadoop.hive.metastore.utils.MetaStoreUtils.getMetaStoreSaslProperties(conf, false)));
        TProcessor processor = saslServer.wrapProcessor(
                new ThriftHiveMetastore.Processor<>(handler));

        transportFactory = logWraps(transportFactory);
        processor = logProcesses(processor);

        TProtocolFactory protocolFactory = new TBinaryProtocol.Factory();
        TProtocolFactory inputProtocolFactory =
                new TBinaryProtocol.Factory(true, true, 100 * 1024 * 1024L, 100 * 1024 * 1024L);

        org.apache.thrift.transport.TServerSocket serverSocket =
                org.apache.hadoop.hive.metastore.utils.SecurityUtils.getServerSocket(null, port);
        TThreadPoolServer.Args serverArgs = new TThreadPoolServer.Args(serverSocket)
                .processor(processor)
                .transportFactory(transportFactory)
                .protocolFactory(protocolFactory)
                .inputProtocolFactory(inputProtocolFactory);

        TServer server = new TThreadPoolServer(serverArgs);


        Thread serverThread = new Thread(() -> {
            try {
                server.serve();
                System.err.println("[hms-conn] serve() returned");
            } catch (Throwable t) {
                System.err.println("[hms-conn] serve crashed:");
                t.printStackTrace();
                Runtime.getRuntime().halt(1);
            }
        }, "metastore-server");
        serverThread.setDaemon(true);
        serverThread.start();

        waitForPort(port);
        createEventDatabase(conf, port);
        issueDelegationToken(conf, port);
        System.out.println("HMS_READY");
        System.out.flush();
        new CountDownLatch(1).await(); // park forever; the fixture kills us
    }


    private static TTransportFactory logWraps(TTransportFactory inner) {
        return new TTransportFactory() {
            @Override public TTransport getTransport(TTransport base) {
                System.err.println("[hms-conn] getTransport — negotiating SASL for a new connection");
                try {
                    TTransport wrapped = inner.getTransport(base);
                    System.err.println("[hms-conn] SASL negotiation SUCCEEDED");
                    return wrapped;
                } catch (RuntimeException failure) {
                    System.err.println("[hms-conn] SASL negotiation FAILED: " + failure);
                    throw failure;
                } catch (Error failure) {
                    System.err.println("[hms-conn] SASL negotiation FAILED: " + failure);
                    throw failure;
                } catch (Throwable failure) {
                    // checked exceptions from the delegate are transport failures
                    // in all cases here; rethrown unchecked so the worker's own
                    // error path logs them identically
                    System.err.println("[hms-conn] SASL negotiation FAILED: " + failure);
                    throw new RuntimeException(failure);
                }
            }
        };
    }

    private static TProcessor logProcesses(TProcessor inner) {
        return (in, out) -> {
            System.err.println("[hms-proc] message arriving");
            try {
                inner.process(in, out);
                System.err.println("[hms-proc] message processed");
            } catch (Throwable failure) {
                System.err.println("[hms-proc] message FAILED: " + failure);
                failure.printStackTrace();
                throw failure;
            }
        };
    }

    private static void waitForPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 120_000;
        while (System.currentTimeMillis() < deadline) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress("localhost", port), 500);
                System.err.println("[hms-conn] waitForPort probe connected (will EOF server-side — expected)");
                return;
            } catch (Exception connectFailed) {
                Thread.sleep(250);
            }
        }
        System.err.println("HMS server never opened port " + port);
        System.exit(1);
    }

    /**
     * Creates the database THROUGH the authenticated Thrift path — a local
     * handler would skip the SASL machinery this fixture exists to exercise.
     */
    /**
     * Issues a delegation token and prints it for the Go acceptance to use.
     *
     * <p>This is how work that outlives an interactive login authenticates: a
     * job obtains a token while it still holds a Kerberos ticket, and every
     * task presents the token instead. It is the credential a YARN container,
     * an Oozie action or a Spark executor actually has, so a client that only
     * speaks GSSAPI cannot be used from any of them — and testing only the
     * Kerberos path leaves that entire population unproven.
     */
    private static void issueDelegationToken(Configuration conf, int port) throws Exception {
        // Minted from the secret manager rather than through
        // get_delegation_token: that RPC routes into HiveMetaStore's static
        // delegation-token manager, which only the real startMetaStore
        // assigns, so on this clone it throws. The server validates against
        // this same manager.
        if (TOKEN_MANAGER == null) {
            System.out.println("HMS_DELEGATION_TOKEN_ERROR=no secret manager");
            return;
        }
        try {
            String owner = UserGroupInformation.getCurrentUser().getShortUserName();
            String token = TOKEN_MANAGER.getDelegationToken(owner, owner, "127.0.0.1");
            // Terminated: log4j writes to the same stream and its next line can
            // land glued to the token with no whitespace between, which turned
            // the token into undecodable base64 in one acceptance run.
            System.out.println("HMS_DELEGATION_TOKEN=" + token + ";");
        } catch (Exception e) {
            System.out.println("HMS_DELEGATION_TOKEN_ERROR=" + e);
        }
    }

    private static void createEventDatabase(Configuration conf, int port) throws Exception {
        Configuration clientConf = new Configuration(conf);
        MetastoreConf.setVar(clientConf, ConfVars.THRIFT_URIS, "thrift://localhost:" + port);
        IMetaStoreClient client = new HiveMetaStoreClient(clientConf);
        try {
            Database database = new Database();
            database.setName("sales");
            database.setDescription("acceptance event source");
            database.setLocationUri(
                    MetastoreConf.getVar(conf, ConfVars.WAREHOUSE) + "/sales.db");
            client.createDatabase(database);
        } finally {
            client.close();
        }
    }
}
