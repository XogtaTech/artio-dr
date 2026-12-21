// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.

package com.xogtatech.artio.acceptance;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStreamReader;
import java.io.FileWriter;
import java.io.InputStream;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.key.kms.KMSClientProvider;
import org.apache.hadoop.crypto.key.kms.server.KMSConfiguration;
import org.apache.hadoop.crypto.key.kms.server.MiniKMS;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.FileEncryptionInfo;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.CreateEncryptionZoneFlag;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.http.HttpConfig;
import org.apache.hadoop.minikdc.MiniKdc;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.ssl.KeyStoreTestUtil;

public final class SecureHadoopFixture {
    // Ports for the metastore and the optional wire-dump proxy in front of it.
    //
    // The proxy is a debugging aid, not part of what this test asserts, so the
    // client talks straight to the metastore unless ARTIO_WIRE_DUMP is set.
    // Leaving it permanently inline would put an extra process in the path of
    // every acceptance run and make its failures read as protocol faults.
    private static final int HMS_PORT = 29083;
    private static final int WIRE_DUMP_PORT = 29084;

    private static final String KEY_NAME = "dr-key";
    private static final Path ENCRYPTION_ZONE = new Path("/ez");

    // A second zone under its own key, so a copy between the two decrypts
    // under one key and re-encrypts under another — the key-disjoint case a
    // single-key fixture cannot reach.
    static final String KEY_DISJOINT_PAYLOAD =
            "artio-dr key-disjoint payload: written under primary-key\n";
    private static final String SOURCE_KEY_NAME = "primary-key";
    private static final Path SOURCE_ENCRYPTION_ZONE = new Path("/ez-primary");
    private static final Path ENCRYPTED_FILE = new Path(ENCRYPTION_ZONE, "go-payload");
    private static final byte[] PAYLOAD =
            "artio-dr secure hdfs acceptance payload\n".getBytes(StandardCharsets.UTF_8);

    private SecureHadoopFixture() {
    }

    public static void main(String[] args) throws Exception {
        File baseDir = Files.createTempDirectory("artio-secure-hadoop-").toFile();
        MiniKdc kdc = null;
        MiniKMS kms = null;
        MiniDFSCluster cluster = null;
        String keystoresDir = null;
        String sslConfDir = null;
        try {
            String qop = System.getenv().getOrDefault("ARTIO_QOP", "authentication");
            System.out.println("QOP=" + qop);
            System.out.println("SERVERS: Hadoop " + org.apache.hadoop.util.VersionInfo.getVersion()
                    + " (NameNode, DataNode, KMS, KDC) on Java " + System.getProperty("java.version"));

            Properties kdcConf = MiniKdc.createConf();
            kdc = new MiniKdc(kdcConf, baseDir);
            kdc.start();

            File keytab = new File(baseDir, "artio.keytab");
            kdc.createPrincipal(keytab, "hdfs/localhost", "HTTP/localhost", "hive/localhost");
            String realm = kdc.getRealm();
            String hdfsPrincipal = "hdfs/localhost@" + realm;
            String httpPrincipal = "HTTP/localhost@" + realm;

            HdfsConfiguration baseConf = new HdfsConfiguration();
            SecurityUtil.setAuthenticationMethod(
                    UserGroupInformation.AuthenticationMethod.KERBEROS, baseConf);
            UserGroupInformation.setConfiguration(baseConf);
            baseConf.set("dfs.namenode.kerberos.principal", hdfsPrincipal);
            baseConf.set("dfs.namenode.keytab.file", keytab.getAbsolutePath());
            baseConf.set("dfs.datanode.kerberos.principal", hdfsPrincipal);
            baseConf.set("dfs.datanode.keytab.file", keytab.getAbsolutePath());
            baseConf.set("dfs.web.authentication.kerberos.principal", httpPrincipal);
            baseConf.setBoolean("dfs.block.access.token.enable", true);
            // Separately settable so a failure can be attributed: RPC
            // protection and block-transfer protection are different SASL
            // negotiations on different sockets, and conflating them makes a
            // fault in one look like a fault in the other.
            String dataQop = System.getenv().getOrDefault("ARTIO_DATA_QOP", qop);
            System.out.println("RPC_QOP=" + qop + " DATA_QOP=" + dataQop);
            baseConf.set("hadoop.rpc.protection", qop);
            baseConf.set("dfs.data.transfer.protection", dataQop);
            // Deliberately NOT setting dfs.encrypt.data.transfer. That flag
            // makes the client negotiate privacy whatever dataQop says, so
            // setting it here silently turned the "integrity" case into a
            // privacy case. Cloudera clusters set dfs.data.transfer.protection
            // on its own, which is what this now reproduces.
            baseConf.set("dfs.http.policy", HttpConfig.Policy.HTTPS_ONLY.name());
            baseConf.set("dfs.namenode.https-address", "localhost:0");
            baseConf.set("dfs.datanode.https.address", "localhost:0");
            baseConf.set("dfs.journalnode.https-address", "localhost:0");
            // The metastore creates warehouse directories as the calling
            // user (Hive 3's doAs), as on a Cloudera cluster, which grants
            // the hive service the same.
            baseConf.set("hadoop.proxyuser.hive.hosts", "*");
            baseConf.set("hadoop.proxyuser.hive.groups", "*");
            baseConf.setInt("ipc.client.connect.max.retries.on.sasl", 10);
            baseConf.setInt("hadoop.security.kms.client.encrypted.key.cache.size", 4);
            baseConf.setFloat("hadoop.security.kms.client.encrypted.key.cache.low-watermark", 0.5f);

            keystoresDir = baseDir.getAbsolutePath();
            sslConfDir = KeyStoreTestUtil.getClasspathDir(SecureHadoopFixture.class);
            KeyStoreTestUtil.setupSSLConfig(keystoresDir, sslConfDir, baseConf, false);
            baseConf.set("dfs.client.https.keystore.resource",
                    KeyStoreTestUtil.getClientSSLConfigFileName());
            baseConf.set("dfs.https.server.keystore.resource",
                    KeyStoreTestUtil.getServerSSLConfigFileName());

            writeKmsConfiguration(baseDir, keytab);
            kms = new MiniKMS.Builder().setKmsConfDir(baseDir).build();
            kms.start();

            String keyProviderURI = KMSClientProvider.SCHEME_NAME + "://"
                    + kms.getKMSUrl().toExternalForm().replace("://", "@");
            baseConf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_KEY_PROVIDER_PATH,
                    keyProviderURI);
            baseConf.setBoolean("dfs.namenode.delegation.token.always-use-key", true);

            HdfsConfiguration clusterConf = new HdfsConfiguration(baseConf);
            cluster = new MiniDFSCluster.Builder(clusterConf).numDataNodes(1).build();
            cluster.waitActive();

            try (DistributedFileSystem fs = cluster.getFileSystem()) {
                DFSTestUtil.createKey(KEY_NAME, cluster, clusterConf);
                DFSTestUtil.createKey(SOURCE_KEY_NAME, cluster, clusterConf);
                fs.mkdirs(ENCRYPTION_ZONE, new FsPermission((short) 0777));
                HdfsAdmin admin = new HdfsAdmin(cluster.getURI(), clusterConf);
                admin.createEncryptionZone(ENCRYPTION_ZONE, KEY_NAME,
                        EnumSet.of(CreateEncryptionZoneFlag.NO_TRASH));

                fs.mkdirs(SOURCE_ENCRYPTION_ZONE, new FsPermission((short) 0777));
                admin.createEncryptionZone(SOURCE_ENCRYPTION_ZONE, SOURCE_KEY_NAME,
                        EnumSet.of(CreateEncryptionZoneFlag.NO_TRASH));
                // Seed the source zone with content the Go client will copy
                // across the key boundary.
                try (org.apache.hadoop.fs.FSDataOutputStream out =
                             fs.create(new Path(SOURCE_ENCRYPTION_ZONE, "source-payload"))) {
                    out.write(KEY_DISJOINT_PAYLOAD.getBytes(StandardCharsets.UTF_8));
                }

                // The metastore writes database directories under the
                // warehouse root as the hive principal; MiniDFS's superuser is
                // whoever started this JVM, so open the tree up.
                Path warehouse = new Path("/warehouse");
                fs.mkdirs(warehouse, new FsPermission((short) 0777));
                fs.setPermission(warehouse, new FsPermission((short) 0777));

                // Java control: write and read a block through the SAME
                // encryption zone and the SAME QOP the Go client will use.
                //
                // Cloudera BDR runs DistCp — an ordinary Java Hadoop client —
                // against auth-int and auth-conf clusters in production, so a
                // Java client must succeed here. If it does and the Go client
                // does not, the fault is the Go client's. If Java fails too,
                // the fixture is misconfigured and every conclusion drawn from
                // it is worthless.
                javaControlReadWrite(fs);

                Process hmsServer = startHmsServer(kdc, keytab,
                        cluster.getNameNode().getNameNodeAddress().getHostString()
                                + ":" + cluster.getNameNode().getNameNodeAddress().getPort(), qop);
                Process proxy = wireDumpEnabled() ? startWireDumpProxy() : null;
                try {
                    runGoAcceptance(cluster, kms, kdc, keytab, qop, dataQop, DELEGATION_TOKEN);
                    verifyEncryptedWrite(fs);
                    runDrJavaClient(cluster, kms, kdc, keytab, qop, dataQop);
                } finally {
                    if (proxy != null) {
                        proxy.destroyForcibly();
                    }
                    hmsServer.destroyForcibly();
                }
            }

            System.out.println("SECURE_HADOOP_ACCEPTANCE=PASS");
        } finally {
            if (cluster != null) {
                cluster.shutdown();
            }
            if (kms != null) {
                kms.stop();
            }
            if (kdc != null) {
                kdc.stop();
            }
            if (keystoresDir != null && sslConfDir != null) {
                KeyStoreTestUtil.cleanupSSLConfig(keystoresDir, sslConfDir);
            }
            FileUtil.fullyDelete(baseDir);
        }
    }

    private static void writeKmsConfiguration(File baseDir, File keytab) throws Exception {
        Configuration kmsConf = new Configuration(false);
        kmsConf.set(KMSConfiguration.KEY_PROVIDER_URI,
                "jceks://file@" + new Path(baseDir.toString(), "kms.keystore").toUri());
        kmsConf.set("hadoop.kms.authentication.type", "kerberos");
        kmsConf.set("hadoop.kms.authentication.kerberos.keytab", keytab.getAbsolutePath());
        kmsConf.set("hadoop.kms.authentication.kerberos.principal", "HTTP/localhost");
        kmsConf.set("hadoop.kms.authentication.kerberos.name.rules", "DEFAULT");
        for (String operation : Arrays.asList(
                "CREATE", "DELETE", "ROLLOVER", "GET", "GET_KEYS", "GET_METADATA",
                "SET_KEY_MATERIAL", "GENERATE_EEK", "DECRYPT_EEK")) {
            kmsConf.set("hadoop.kms.acl." + operation, "hdfs");
        }
        kmsConf.set("hadoop.kms.key.default.acl.ALL", "hdfs");
        try (Writer writer = new FileWriter(new File(baseDir, "kms-site.xml"))) {
            kmsConf.writeXml(writer);
        }
    }

    /**
     * Forks the kerberized Hive Metastore on an isolated classpath (Hive and
     * Hadoop disagree about guava in one JVM), waits for its ready marker.
     */
    private static Process startHmsServer(MiniKdc kdc, File keytab, String namenode, String qop)
            throws Exception {
        String classpath = System.getenv("HMS_SERVER_CLASSPATH");
        if (classpath == null || classpath.trim().isEmpty()) {
            throw new IllegalStateException(
                    "HMS_SERVER_CLASSPATH must point at the hms-server module's jars");
        }
        File derbyDir = new File(keytab.getParentFile(), "hms-metastore-db");
        Process server = new ProcessBuilder( // nosemgrep: java.lang.security.audit.command-injection-process-builder.command-injection-process-builder -- test fixture only; an argv list (no shell) starting the fixture's own JVMs
                hmsJava(),
                // Hive 4.2's HiveMetaStore class carries its HTTP transport,
                // compiled against libthrift 0.16, whose TServlet was a javax
                // servlet; current libthrift's is a jakarta one, so the class
                // fails bytecode verification as a whole although this
                // fixture never starts the HTTP transport. HMSHandler loads
                // the class for every call (its audit log), so the metastore
                // JVM skips verification of application classes.
                "-XX:+UnlockDiagnosticVMOptions", "-XX:-BytecodeVerificationRemote",
                "-Djava.security.krb5.conf=" + kdc.getKrb5conf().getAbsolutePath(),
                "-cp", classpath, hmsMain(),
                kdc.getRealm(),
                keytab.getAbsolutePath(),
                String.valueOf(HMS_PORT),
                new File(derbyDir, "db").getAbsolutePath(),
                "hdfs://" + namenode,
                "/warehouse",
                qop)
                .redirectErrorStream(true)
                .start();
        // Drain the child for as long as it runs, not just until it is ready.
        // The HMS logs Thrift at DEBUG, so the 64KB pipe fills within seconds;
        // the next write then blocks forever inside a log call holding the
        // PrintStream monitor, and every server thread that logs blocks behind
        // it — including the one accepting the next connection.
        BlockingQueue<String> lines = new LinkedBlockingQueue<>();
        Thread pump = new Thread(() -> {
            try (BufferedReader serverOut = new BufferedReader(new InputStreamReader(
                    server.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = serverOut.readLine()) != null) {
                    System.out.println(line);
                    lines.offer(line);
                }
            } catch (IOException e) {
                // The server exited; startup below reports that.
            }
        }, "hms-output-pump");
        pump.setDaemon(true);
        pump.start();

        long deadline = System.currentTimeMillis() + 180_000;
        while (System.currentTimeMillis() < deadline) {
            String line = lines.poll(250, TimeUnit.MILLISECONDS);
            if (line == null) {
                if (!server.isAlive()) {
                    throw new IllegalStateException("HMS server exited during startup");
                }
                continue;
            }
            // Matched anywhere in the line: println and log4j interleave on
            // the same stream without a newline, so the token can arrive glued
            // to the tail of a stack frame.
            String token = markerValue(line, "HMS_DELEGATION_TOKEN=");
            if (token != null) {
                DELEGATION_TOKEN = token;
                System.out.println("[fixture] captured a delegation token, "
                        + token.length() + " chars");
            }
            if (line.contains("HMS_DELEGATION_TOKEN_ERROR=")) {
                System.out.println("[fixture] no delegation token was minted; "
                        + "the DIGEST-MD5 path will be skipped");
            }
            if (line.contains("HMS_READY")) {
                return server;
            }
        }
        throw new IllegalStateException("HMS server did not become ready within 180s");
    }

    /**
     * Value following a marker, up to the first whitespace or ';'; null if
     * absent. The metastore terminates the token with ';' because a log line
     * can follow it on the same line with no whitespace between.
     */
    private static String markerValue(String line, String marker) {
        int at = line.indexOf(marker);
        if (at < 0) {
            return null;
        }
        String rest = line.substring(at + marker.length());
        int end = 0;
        while (end < rest.length() && rest.charAt(end) != ';'
                && !Character.isWhitespace(rest.charAt(end))) {
            end++;
        }
        return end == 0 ? null : rest.substring(0, end);
    }

    /** The delegation token the metastore minted at startup, or empty. */
    private static String DELEGATION_TOKEN = "";


    /** Whether to interpose the wire-dump proxy; opt-in, for debugging only. */
    private static boolean wireDumpEnabled() {
        String flag = System.getenv("ARTIO_WIRE_DUMP");
        return flag != null && !flag.isEmpty();
    }

    /**
     * The JVM for the metastore's classpath: HMS_JAVA when set (the image
     * runs the metastore on Java 21, which Hive 4.2 and Derby 10.17
     * need), else "java".
     */
    private static String hmsJava() {
        String java = System.getenv("HMS_JAVA");
        return java == null || java.trim().isEmpty() ? "java" : java;
    }

    /**
     * The metastore's main class: HMS_SERVER_MAIN when set (the CDP-floor
     * image runs Hive 3.1's), else the Hive 4 server.
     */
    private static String hmsMain() {
        String main = System.getenv("HMS_SERVER_MAIN");
        return main == null || main.trim().isEmpty()
                ? "com.xogtatech.artio.acceptance.KerberizedHmsServer" : main;
    }

    /**
     * Artio DR's own Java client, in its own JVM: the daemon JAR's Hadoop
     * client and Hive metastore client on the daemon's Java, against this
     * cluster. Runs when DR_JAVA and DR_CLIENT_CLASSPATH are set (the
     * CDP-floor image, where the servers are older releases than the client).
     */
    private static void runDrJavaClient(MiniDFSCluster cluster, MiniKMS kms, MiniKdc kdc, File keytab,
            String qop, String dataQop) throws Exception {
        String java = System.getenv("DR_JAVA");
        String classpath = System.getenv("DR_CLIENT_CLASSPATH");
        if (java == null || java.trim().isEmpty() || classpath == null || classpath.trim().isEmpty()) {
            return;
        }
        String namenode = cluster.getNameNode().getNameNodeAddress().getHostString()
                + ":" + cluster.getNameNode().getNameNodeAddress().getPort();
        Process process = new ProcessBuilder( // nosemgrep: java.lang.security.audit.command-injection-process-builder.command-injection-process-builder -- test fixture only; an argv list (no shell) starting the fixture's own JVMs
                java,
                "-Djava.security.krb5.conf=" + kdc.getKrb5conf().getAbsolutePath(),
                "-cp", classpath, "com.xogtatech.artio.dr.acceptance.DrClientCheck",
                namenode, kms.getKMSUrl().toExternalForm(), keytab.getAbsolutePath(), kdc.getRealm(),
                "127.0.0.1:" + HMS_PORT, qop, dataQop)
                .redirectErrorStream(true)
                .start();
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            System.out.println("[dr-java] " + line);
        }
        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new IllegalStateException("DR Java client check exited " + exitCode);
        }
    }

    private static Process startWireDumpProxy() throws Exception {
        String classpath = System.getenv("HMS_SERVER_CLASSPATH");
        Process proxy = new ProcessBuilder( // nosemgrep: java.lang.security.audit.command-injection-process-builder.command-injection-process-builder -- test fixture only; an argv list (no shell) starting the fixture's own JVMs
                hmsJava(), "-cp", classpath,
                "com.xogtatech.artio.acceptance.WireDumpProxy",
                String.valueOf(WIRE_DUMP_PORT), String.valueOf(HMS_PORT))
                .redirectErrorStream(true)
                .start();
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(proxy.getInputStream(), StandardCharsets.UTF_8));
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            if (reader.ready()) {
                String line = reader.readLine();
                System.out.println("[proxy] " + line);
                if (line.startsWith("PROXY_READY")) {
                    // keep draining in the background so dumps stream out
                    Thread drain = new Thread(() -> {
                        try {
                            String rest;
                            while ((rest = reader.readLine()) != null) {
                                System.out.println("[proxy] " + rest);
                            }
                        } catch (Exception ignored) {}
                    });
                    drain.setDaemon(true);
                    drain.start();
                    return proxy;
                }
            }
            if (!proxy.isAlive()) {
                throw new IllegalStateException("wire dump proxy exited");
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("proxy did not become ready");
    }

    private static void runGoAcceptance(
            MiniDFSCluster cluster, MiniKMS kms, MiniKdc kdc, File keytab, String qop, String dataQop,
            String delegationToken) throws Exception {
        String namenode = cluster.getNameNode().getNameNodeAddress().getHostString()
                + ":" + cluster.getNameNode().getNameNodeAddress().getPort();
        Process process = new ProcessBuilder(
                "/opt/artio/secure-hadoop-acceptance",
                "--namenode", namenode,
                "--kms-url", kms.getKMSUrl().toExternalForm(),
                // MiniKMS serves plain http on localhost: a development
                // loopback, which the KMS client refuses unless told.
                "--allow-loopback-http",
                "--krb5-conf", kdc.getKrb5conf().getAbsolutePath(),
                "--keytab", keytab.getAbsolutePath(),
                "--realm", kdc.getRealm(),
                "--principal", "hdfs/localhost",
                "--namenode-spn", "hdfs/localhost",
                "--kms-spn", "HTTP/localhost",
                "--encrypted-path", ENCRYPTED_FILE.toString(),
                "--hms", "127.0.0.1:" + (wireDumpEnabled() ? WIRE_DUMP_PORT : HMS_PORT),
                "--hms-spn", "hive/localhost",
                "--qop", qop,
                "--data-qop", dataQop,
                "--delegation-token", delegationToken)
                .redirectErrorStream(true)
                .start();
        // Stream line by line: a hung child must show its progress in the
        // fixture log, not vanish into a buffer until exit.
        StringBuilder tail = new StringBuilder();
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            System.out.println("[go] " + line);
            tail.append(line).append('\n');
        }
        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new IllegalStateException("Go acceptance process exited " + exitCode);
        }
    }

    private static void javaControlReadWrite(DistributedFileSystem fs) throws Exception {
        Path probe = new Path(ENCRYPTION_ZONE, "java-control");
        byte[] payload = "java control payload\n".getBytes(StandardCharsets.UTF_8);
        try (org.apache.hadoop.fs.FSDataOutputStream out = fs.create(probe, true)) {
            out.write(payload);
        }
        byte[] readBack = readAll(fs.open(probe));
        if (!java.util.Arrays.equals(payload, readBack)) {
            throw new IllegalStateException(
                    "JAVA_CONTROL=FAIL java client read back " + readBack.length
                            + " bytes, wrote " + payload.length);
        }
        System.out.println("JAVA_CONTROL=PASS java client wrote and read "
                + payload.length + " bytes through the encryption zone");
    }

    private static void verifyEncryptedWrite(DistributedFileSystem fs) throws Exception {
        byte[] decrypted = readAll(fs.open(ENCRYPTED_FILE));
        if (!Arrays.equals(PAYLOAD, decrypted)) {
            throw new AssertionError("decrypted HDFS payload differs from Go input");
        }

        Path rawPath = new Path("/.reserved/raw" + ENCRYPTED_FILE);
        byte[] raw = readAll(fs.open(rawPath));
        if (Arrays.equals(PAYLOAD, raw)) {
            throw new AssertionError("raw HDFS payload is plaintext");
        }

        FileEncryptionInfo info = fs.getClient()
                .getLocatedBlocks(ENCRYPTED_FILE.toString(), 0)
                .getFileEncryptionInfo();
        if (info == null || !KEY_NAME.equals(info.getKeyName())) {
            throw new AssertionError("file is not encrypted with DR key " + KEY_NAME);
        }
    }

    private static byte[] readAll(InputStream input) throws Exception {
        try (InputStream stream = input; ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            for (int n; (n = stream.read(buffer)) > 0; ) {
                output.write(buffer, 0, n);
            }
            return output.toByteArray();
        }
    }
}