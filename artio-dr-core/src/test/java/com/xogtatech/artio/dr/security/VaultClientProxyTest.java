// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import com.xogtatech.artio.dr.common.ProxyEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Vault is reached through HTTPS_PROXY's CONNECT tunnel once the variables are
 * mapped onto the JVM's properties, and the Vault token never goes to the
 * proxy.
 */
class VaultClientProxyTest {

    private static final List<String> PROPERTIES = List.of("https.proxyHost", "https.proxyPort", "http.nonProxyHosts");

    private final Map<String, String> saved = new java.util.HashMap<>();

    // The JDK on macOS fills http.nonProxyHosts from the system's settings;
    // the test starts from none and puts back what was there.
    @BeforeEach
    void clear() {
        PROPERTIES.forEach(k -> {
            saved.put(k, System.getProperty(k));
            System.clearProperty(k);
        });
    }

    @AfterEach
    void restore() {
        saved.forEach((k, v) -> {
            if (v == null) {
                System.clearProperty(k);
            } else {
                System.setProperty(k, v);
            }
        });
    }

    /** Records each request head it is sent and refuses the tunnel. */
    private static final class ConnectRecorder implements AutoCloseable {
        final ServerSocket server;
        final List<String> requests = new CopyOnWriteArrayList<>();

        ConnectRecorder() throws IOException {
            server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress()); // nosemgrep: java.lang.security.audit.crypto.unencrypted-socket.unencrypted-socket -- a loopback test proxy; the tunnelled TLS is the client's
            Thread t = new Thread(this::serve, "connect-recorder");
            t.setDaemon(true);
            t.start();
        }

        private void serve() {
            while (!server.isClosed()) {
                try (Socket s = server.accept()) {
                    InputStream in = s.getInputStream();
                    ByteArrayOutputStream head = new ByteArrayOutputStream();
                    while (!head.toString(StandardCharsets.ISO_8859_1).contains("\r\n\r\n")) {
                        int b = in.read();
                        if (b < 0) {
                            break;
                        }
                        head.write(b);
                    }
                    requests.add(head.toString(StandardCharsets.ISO_8859_1));
                    OutputStream out = s.getOutputStream();
                    out.write("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                } catch (IOException e) {
                    return;
                }
            }
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }

    @Test
    void vaultGoesThroughTheConnectTunnelAndTheTokenStaysInside(@TempDir Path dir) throws Exception {
        try (ConnectRecorder proxy = new ConnectRecorder()) {
            ProxyEnvironment.Mapping mapping = ProxyEnvironment.plan(
                    Map.of("HTTPS_PROXY", "http://ops:pa55word@127.0.0.1:" + proxy.server.getLocalPort(),
                            "NO_PROXY", "vault.direct.test")::get,
                    System::getProperty);
            mapping.properties().forEach(System::setProperty);
            Path token = Files.writeString(dir.resolve("token"), "s.vault-token-value");

            try (VaultClient vault = VaultClient.connect("https://vault.example.test:8200", null, "TOKEN",
                    null, null, token.toString())) {
                assertThatThrownBy(() -> vault.readField("secret/data/x", "y")).isInstanceOf(Exception.class);
            }
            assertThat(proxy.requests).isNotEmpty();
            assertThat(proxy.requests).allMatch(r -> r.startsWith("CONNECT vault.example.test:8200 HTTP/1.1"));
            assertThat(proxy.requests).noneMatch(r -> r.contains("vault-token-value") || r.contains("X-Vault-Token"));
            assertThat(System.getProperty("http.nonProxyHosts")).contains("vault.direct.test", "169.254.*");
        }
    }
}
