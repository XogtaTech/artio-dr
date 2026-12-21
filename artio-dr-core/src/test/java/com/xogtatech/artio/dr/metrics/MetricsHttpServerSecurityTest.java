// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.metrics;

import com.xogtatech.artio.dr.security.ListenerSecurity;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Prometheus endpoint follows the admin API's rule: loopback by default;
 * off loopback, TLS and an authenticated scraper (bearer token or client
 * certificate), or it does not start.
 */
class MetricsHttpServerSecurityTest {

    private static final char[] PASSWORD = "changeit".toCharArray();

    @TempDir
    Path dir;

    private CollectorRegistry registry;
    private MetricsHttpServer server;

    @BeforeEach
    void registry() {
        registry = new CollectorRegistry();
        Counter.build("artio_dr_probe_total", "probe").register(registry).inc();
    }

    @AfterEach
    void stop() {
        if (server != null) {
            server.close();
        }
    }

    @Test
    void theDefaultBindsLoopbackOnly() throws Exception {
        server = new MetricsHttpServer(0, registry);
        server.start();
        int port = server.getPort();
        assertThat(get("http://127.0.0.1:" + port + "/metrics", null, null)).isEqualTo(200);
        // Before, the endpoint bound 0.0.0.0: it answered on every interface.
        String external = nonLoopbackAddress();
        if (external != null) {
            // nosemgrep: java.lang.security.audit.crypto.unencrypted-socket.unencrypted-socket -- a bare TCP connect that must fail: it proves the port is not open off loopback; nothing is sent
            try (Socket socket = new Socket()) {
                assertThatThrownBy(() -> socket.connect(new InetSocketAddress(external, port), 1000))
                        .isInstanceOf(IOException.class);
            }
        }
    }

    @Test
    void offLoopbackWithoutTlsAndAuthenticationIsRefused() throws Exception {
        ListenerSecurity.Tls tlsOnly = new ListenerSecurity.Tls(keyPair("server"), PASSWORD, null, null);
        for (MetricsHttpServer candidate : List.of(
                new MetricsHttpServer(0, registry, "0.0.0.0", null, null),
                new MetricsHttpServer(0, registry, "0.0.0.0", "t", null),
                new MetricsHttpServer(0, registry, "0.0.0.0", null, tlsOnly))) {
            assertThatThrownBy(candidate::start).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("not a loopback address")
                    .hasMessageContaining("metrics.tls.keyStore");
        }
    }

    @Test
    void aTokenIsRequiredOfEveryScrape() throws Exception {
        server = new MetricsHttpServer(0, registry, "127.0.0.1", "scrape-token", null);
        server.start();
        String url = "http://127.0.0.1:" + server.getPort() + "/metrics";
        assertThat(get(url, null, null)).isEqualTo(401);
        assertThat(get(url, "Bearer wrong", null)).isEqualTo(401);
        assertThat(get(url, "scrape-token", null)).isEqualTo(401);
        assertThat(get(url, "Bearer scrape-token", null)).isEqualTo(200);
    }

    @Test
    void offLoopbackTlsWithATokenServesAnAuthenticatedScrape() throws Exception {
        Path serverStore = keyPair("server");
        Path serverTrust = trustStoreOf(serverStore, "server", "server-trust");
        server = new MetricsHttpServer(0, registry, "0.0.0.0", "scrape-token",
                new ListenerSecurity.Tls(serverStore, PASSWORD, null, null));
        server.start();
        String url = "https://localhost:" + server.getPort() + "/metrics";
        SSLContext client = context(null, serverTrust);
        assertThat(get(url, null, client)).isEqualTo(401);
        assertThat(get(url, "Bearer scrape-token", client)).isEqualTo(200);
    }

    @Test
    void mutualTlsServesOnlyAScraperWithACertificate() throws Exception {
        Path serverStore = keyPair("server");
        Path clientStore = keyPair("client");
        Path trust = trustStoreOf(clientStore, "client", "client-trust");
        Path serverTrust = trustStoreOf(serverStore, "server", "server-trust");
        server = new MetricsHttpServer(0, registry, "0.0.0.0", null,
                new ListenerSecurity.Tls(serverStore, PASSWORD, trust, PASSWORD));
        server.start();
        String url = "https://localhost:" + server.getPort() + "/metrics";
        assertThatThrownBy(() -> get(url, null, context(null, serverTrust))).isInstanceOf(IOException.class);
        assertThat(get(url, null, context(clientStore, serverTrust))).isEqualTo(200);
    }

    // ── helpers ────────────────────────────────────────────────────────────

    private static String nonLoopbackAddress() throws IOException {
        for (NetworkInterface nic : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            if (!nic.isUp() || nic.isLoopback()) continue;
            for (InetAddress address : Collections.list(nic.getInetAddresses())) {
                if (address instanceof Inet4Address && !address.isLoopbackAddress()) {
                    return address.getHostAddress();
                }
            }
        }
        return null;
    }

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
            kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(load(keyStore), PASSWORD);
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
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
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
