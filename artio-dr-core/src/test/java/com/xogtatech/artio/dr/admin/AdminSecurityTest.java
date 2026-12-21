// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.admin;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Off loopback the admin API needs TLS and an authenticated client; with a
 * token set, every endpoint needs it, reads included.
 */
class AdminSecurityTest {

    private static final char[] PASSWORD = "changeit".toCharArray();

    @TempDir
    Path dir;

    private AdminHttpServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.close();
        }
    }

    private static HealthProvider healthy() {
        return () -> new HealthCheck(com.xogtatech.artio.dr.common.HaRole.ACTIVE,
                com.xogtatech.artio.dr.common.DaemonPhase.LIVE, true, 0L, 0L, 0L);
    }

    private AdminHttpServer admin(String bind, String token, com.xogtatech.artio.dr.security.ListenerSecurity.Tls tls) {
        return new AdminHttpServer(0, healthy(), () -> { }, id -> id, bind, token, tls);
    }

    @Test
    void loopbackIsRecognisedWithoutResolvingNames() {
        for (String host : List.of("127.0.0.1", "127.1.2.3", "localhost", "::1", "[::1]")) {
            assertThat(AdminHttpServer.isLoopback(host)).as(host).isTrue();
        }
        for (String host : List.of("0.0.0.0", "10.0.0.5", "::", "admin.example.com", "127.example.com", "")) {
            assertThat(AdminHttpServer.isLoopback(host)).as(host).isFalse();
        }
    }

    @Test
    void offLoopbackWithoutTlsAndAuthenticationIsRefused() throws Exception {
        Path serverStore = keyPair("server");
        com.xogtatech.artio.dr.security.ListenerSecurity.Tls tlsOnly = new com.xogtatech.artio.dr.security.ListenerSecurity.Tls(serverStore, PASSWORD, null, null);
        for (AdminHttpServer candidate : List.of(admin("0.0.0.0", null, null), admin("0.0.0.0", "t", null),
                admin("0.0.0.0", null, tlsOnly))) {
            assertThatThrownBy(candidate::start).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not a loopback address");
        }
    }

    @Test
    void aTokenGatesReadsToo() throws Exception {
        server = admin("127.0.0.1", "right-token", null);
        server.start();
        int port = server.getPortForTest();
        assertThat(get("http://127.0.0.1:" + port + "/health", null, null)).isEqualTo(401);
        assertThat(get("http://127.0.0.1:" + port + "/admin/watermark", null, null)).isEqualTo(401);
        assertThat(get("http://127.0.0.1:" + port + "/health", "Bearer right-token", null)).isEqualTo(200);
    }

    @Test
    void mutualTlsServesOnlyAClientWithACertificate() throws Exception {
        Path serverStore = keyPair("server");
        Path clientStore = keyPair("client");
        Path trust = trustStoreOf(clientStore, "client", "client-trust");
        Path serverTrust = trustStoreOf(serverStore, "server", "server-trust");
        server = admin("0.0.0.0", null, new com.xogtatech.artio.dr.security.ListenerSecurity.Tls(serverStore, PASSWORD, trust, PASSWORD));
        server.start();
        String url = "https://localhost:" + server.getPortForTest() + "/health";

        SSLContext anonymous = context(null, serverTrust);
        assertThatThrownBy(() -> get(url, null, anonymous)).isInstanceOf(IOException.class);
        assertThat(get(url, null, context(clientStore, serverTrust))).isEqualTo(200);
    }

    // ── helpers ────────────────────────────────────────────────────────────

    private Path keyPair(String name) throws Exception {
        Path store = dir.resolve(name + ".p12");
        keytool("-genkeypair", "-alias", name, "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=localhost", "-ext", "SAN=dns:localhost,ip:127.0.0.1", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", store.toString(), "-storepass", new String(PASSWORD));
        return store;
    }

    private Path trustStoreOf(Path keyStore, String alias, String name) throws Exception {
        Path cert = dir.resolve(alias + ".crt");
        Path trust = dir.resolve(name + ".p12");
        keytool("-exportcert", "-alias", alias, "-keystore", keyStore.toString(),
                "-storepass", new String(PASSWORD), "-rfc", "-file", cert.toString());
        keytool("-importcert", "-noprompt", "-alias", alias, "-file", cert.toString(),
                "-storetype", "PKCS12", "-keystore", trust.toString(), "-storepass", new String(PASSWORD));
        return trust;
    }

    private static void keytool(String... args) throws Exception {
        List<String> command = new java.util.ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(List.of(args));
        // nosemgrep: java.lang.security.audit.command-injection-process-builder.command-injection-process-builder -- the JDK's own keytool from java.home, with argument lists fixed in this test; an argv list, no shell
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes());
        assertThat(process.waitFor()).as(output).isZero();
    }

    private static SSLContext context(Path keyStore, Path trustStore) throws Exception {
        KeyManagerFactory kmf = null;
        if (keyStore != null) {
            KeyStore keys = load(keyStore);
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keys, PASSWORD);
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(load(trustStore));
        SSLContext context = SSLContext.getInstance("TLSv1.3");
        context.init(kmf == null ? null : kmf.getKeyManagers(), tmf.getTrustManagers(), null);
        return context;
    }

    private static KeyStore load(Path path) throws Exception {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(path)) {
            store.load(in, PASSWORD);
        }
        return store;
    }

    private static int get(String url, String auth, SSLContext tls) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        if (tls != null) {
            ((HttpsURLConnection) conn).setSSLSocketFactory(tls.getSocketFactory());
        }
        if (auth != null) {
            conn.setRequestProperty("Authorization", auth);
        }
        int code = conn.getResponseCode();
        conn.disconnect();
        return code;
    }
}
