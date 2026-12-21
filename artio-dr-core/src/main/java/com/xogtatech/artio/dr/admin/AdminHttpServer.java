// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.admin;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import com.xogtatech.artio.dr.common.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.Executors;

/**
 * Built-in admin HTTP server for operator control.
 *
 * <p>Endpoints:
 * <ul>
 *     <li>{@code GET  /health}        — current daemon health snapshot (JSON)
 *     <li>{@code POST /admin/resign}  — planned leadership resignation (active only)
 * </ul>
 *
 * <p>Uses the JDK built-in {@code HttpServer} to avoid pulling in Jetty/Netty
 * for a handful of trivial endpoints. Runs on a small fixed-size executor.
 *
 * <p>Binds to loopback by default so a daemon started with defaults is not
 * reachable from the network. The mutating endpoints (/admin/resign,
 * /admin/watermark/hms) are refused unless a bearer token (adminToken) is
 * configured; take it from a file, never a flag — a flag is in the process
 * list. With a token configured, every endpoint requires it, reads included.
 * The token is compared in constant time.
 *
 * <p>Off loopback the server refuses to start unless it serves TLS (a PKCS#12
 * key store) and authenticates clients, with the token or with client
 * certificates checked against a trust store (mutual TLS).
 */
public final class AdminHttpServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AdminHttpServer.class);
    private static final ObjectMapper JSON = JsonMapper.instance();

    private final int port;
    private final HealthProvider healthProvider;
    private final ResignHandler resignHandler;
    private final HmsWatermarkResetHandler hmsWatermarkResetHandler;   // nullable
    private final String bindAddress;       // "127.0.0.1" unless told otherwise
    private final byte[] adminToken;        // null means mutations are refused
    private final Tls tls;                  // null serves plain http (loopback only)
    private HttpServer server;

    /**
     * The listener's TLS: a PKCS#12 key store holding its certificate and
     * key, and optionally a trust store whose CAs client certificates must
     * chain to, which makes it mutual TLS.
     */
    public record Tls(Path keyStore, char[] keyStorePassword, Path trustStore, char[] trustStorePassword) {
        public Tls {
            Objects.requireNonNull(keyStore, "keyStore");
        }

        public boolean mutual() {
            return trustStore != null;
        }
    }

    /** True for localhost, 127.0.0.0/8 and ::1. Names are not resolved. */
    public static boolean isLoopback(String host) {
        if (host == null) return false;
        String h = host.trim().toLowerCase(Locale.ROOT);
        if (h.startsWith("[") && h.endsWith("]")) h = h.substring(1, h.length() - 1);
        if (h.equals("localhost") || h.equals("::1") || h.equals("0:0:0:0:0:0:0:1")) return true;
        return h.matches("127\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}");
    }

    /**
     * The rule both the config loader and {@link #start()} apply: off
     * loopback, TLS and client authentication (a token or mutual TLS).
     * Returns null when the posture is acceptable, else why it is not.
     */
    public static String exposureProblem(String bindAddress, boolean tokenSet, Tls tls) {
        if (isLoopback(bindAddress)) return null;
        if (tls == null || (!tokenSet && !tls.mutual())) {
            return "admin.bindAddress " + bindAddress + " is not a loopback address, so the admin API would "
                    + "be reachable from the network: configure admin.tls.keyStore, and authenticate clients "
                    + "with admin.tls.trustStore (mutual TLS) or a bearer token in admin.tokenFile "
                    + "(or ARTIO_DR_ADMIN_TOKEN_FILE); or bind 127.0.0.1";
        }
        return null;
    }

    public AdminHttpServer(int port, HealthProvider healthProvider, ResignHandler resignHandler) {
        this(port, healthProvider, resignHandler, null, null, null);
    }

    public AdminHttpServer(int port, HealthProvider healthProvider, ResignHandler resignHandler,
                           HmsWatermarkResetHandler hmsWatermarkResetHandler) {
        this(port, healthProvider, resignHandler, hmsWatermarkResetHandler, null, null);
    }

    /**
     * Full constructor.
     *
     * @param bindAddress address to listen on; null or blank binds loopback
     * @param adminToken  bearer token for the mutating endpoints; null or blank
     *                    disables them — they answer 403 rather than being open
     */
    public AdminHttpServer(int port, HealthProvider healthProvider, ResignHandler resignHandler,
                           HmsWatermarkResetHandler hmsWatermarkResetHandler,
                           String bindAddress, String adminToken) {
        this(port, healthProvider, resignHandler, hmsWatermarkResetHandler, bindAddress, adminToken, null);
    }

    /**
     * Full constructor with TLS.
     *
     * @param tls null serves plain http, which {@link #start()} accepts only
     *            on loopback
     */
    public AdminHttpServer(int port, HealthProvider healthProvider, ResignHandler resignHandler,
                           HmsWatermarkResetHandler hmsWatermarkResetHandler,
                           String bindAddress, String adminToken, Tls tls) {
        this.port = port;
        this.tls = tls;
        this.healthProvider = Objects.requireNonNull(healthProvider, "healthProvider");
        this.resignHandler  = Objects.requireNonNull(resignHandler, "resignHandler");
        this.hmsWatermarkResetHandler = hmsWatermarkResetHandler;
        this.bindAddress = (bindAddress == null || bindAddress.isBlank())
                ? "127.0.0.1" : bindAddress.trim();
        this.adminToken = (adminToken == null || adminToken.isBlank())
                ? null : adminToken.trim().getBytes(StandardCharsets.UTF_8);
    }

    /** Applies an operator-requested HMS watermark reset; returns the stored value. */
    @FunctionalInterface
    public interface HmsWatermarkResetHandler {
        long reset(long newEventId) throws Exception;
    }

    /** Supplies current watermarks for GET /admin/watermark (handoff verification). */
    @FunctionalInterface
    public interface WatermarkProvider {
        com.xogtatech.artio.dr.common.Watermarks current() throws Exception;
    }

    private volatile WatermarkProvider watermarkProvider;   // optional

    public void setWatermarkProvider(WatermarkProvider p) { this.watermarkProvider = p; }

    public void start() throws IOException {
        String problem = exposureProblem(bindAddress, adminToken != null, tls);
        if (problem != null) {
            throw new IllegalStateException("refusing to start the admin API: " + problem);
        }
        InetSocketAddress address = new InetSocketAddress(bindAddress, port);
        if (tls != null) {
            HttpsServer https = HttpsServer.create(address, 0);
            SSLContext context = sslContext(tls);
            https.setHttpsConfigurator(new HttpsConfigurator(context) {
                @Override
                public void configure(HttpsParameters params) {
                    SSLParameters parameters = context.getDefaultSSLParameters();
                    parameters.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
                    parameters.setNeedClientAuth(tls.mutual());
                    params.setSSLParameters(parameters);
                }
            });
            server = https;
        } else {
            server = HttpServer.create(address, 0);
        }
        // With a token configured every endpoint requires it; without one,
        // reads are open (loopback only) and mutations are refused.
        server.createContext("/health",       readGate(new HealthEndpoint()));
        server.createContext("/admin/resign", new TokenGate(new ResignEndpoint()));
        if (hmsWatermarkResetHandler != null) {
            server.createContext("/admin/watermark/hms", new TokenGate(new HmsWatermarkEndpoint()));
        }
        server.createContext("/admin/watermark", readGate(new WatermarkEndpoint()));
        server.setExecutor(Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "artio-dr-admin");
            t.setDaemon(true);
            return t;
        }));
        server.start();
        if (adminToken == null) {
            log.warn("Admin HTTP server listening on {}:{} — /admin/resign and "
                   + "/admin/watermark/hms are REFUSED (no admin token set; "
                   + "ARTIO_DR_ADMIN_TOKEN_FILE). Reads stay open.",
                     bindAddress, port);
        } else {
            log.info("Admin {} server listening on {}:{} (every endpoint requires "
                   + "the admin token)", tls == null ? "HTTP" : "HTTPS", bindAddress, port);
        }
    }

    private HttpHandler readGate(HttpHandler next) {
        return adminToken == null ? next : new TokenGate(next);
    }

    private static SSLContext sslContext(Tls tls) throws IOException {
        try {
            KeyStore keys = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(tls.keyStore())) {
                keys.load(in, tls.keyStorePassword());
            }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keys, tls.keyStorePassword());
            TrustManagerFactory tmf = null;
            if (tls.trustStore() != null) {
                KeyStore trust = KeyStore.getInstance("PKCS12");
                try (InputStream in = Files.newInputStream(tls.trustStore())) {
                    trust.load(in, tls.trustStorePassword());
                }
                tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(trust);
            }
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(kmf.getKeyManagers(), tmf == null ? null : tmf.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException e) {
            throw new IOException("admin TLS: " + e.getMessage(), e);
        }
    }

    /**
     * Wraps a mutating handler with the token check. A handler behind this
     * gate answers 403 when no token is configured, and 401 when one is but
     * the request does not carry it. The comparison is constant time, so a
     * wrong guess cannot be told from a wrong byte.
     */
    private final class TokenGate implements HttpHandler {
        private final HttpHandler next;

        private TokenGate(HttpHandler next) {
            this.next = Objects.requireNonNull(next, "next");
        }

        @Override
        public void handle(HttpExchange ex) throws IOException {
            if (adminToken == null) {
                respond(ex, 403, "{\"error\":\"admin mutations are disabled: "
                        + "set ARTIO_DR_ADMIN_TOKEN_FILE to enable them\"}");
                return;
            }
            String header = ex.getRequestHeaders().getFirst("Authorization");
            if (header == null || !header.regionMatches(true, 0, "Bearer ", 0, 7)) {
                respond(ex, 401, "{\"error\":\"admin token required\"}");
                return;
            }
            byte[] given = header.substring(7).trim().getBytes(StandardCharsets.UTF_8);
            if (given.length != adminToken.length
                    || !java.security.MessageDigest.isEqual(given, adminToken)) {
                log.warn("Admin request to {} refused: token mismatch",
                         ex.getRequestURI().getPath());
                respond(ex, 401, "{\"error\":\"admin token required\"}");
                return;
            }
            next.handle(ex);
        }
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
            log.info("Admin HTTP server stopped");
        }
    }

    // ── Test accessors (visible for testing) ───────────────────────────────

    /** The bound port; valid after start(). Port 0 resolves to the actual one. */
    int getPortForTest() {
        return server == null ? -1 : server.getAddress().getPort();
    }

    /** The address actually bound, so tests can pin the loopback default. */
    String getBindAddressForTest() {
        return bindAddress;
    }

    // ── Endpoints ──────────────────────────────────────────────────────────

    private final class HealthEndpoint implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            if (!"GET".equals(ex.getRequestMethod())) {
                respond(ex, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            HealthCheck snapshot = healthProvider.snapshot();
            int status = snapshot.isHealthy() ? 200 : 503;
            respond(ex, status, JSON.writeValueAsString(snapshot));
        }
    }

    /**
     * POST /admin/watermark/hms?eventId=NNN
     *
     * Resets the HMS replication watermark — the recovery step after an
     * {@code HmsBootstrapper} run (set to the bootstrap's printed
     * resumeFromEventId) or after acknowledging a notification-log gap.
     * Requires a daemon restart (or HMS stream restart) to take effect,
     * which the operator performs as the final step of the documented
     * bootstrap procedure.
     */
    /**
     * GET /admin/watermark — current replication watermarks as JSON.
     *
     * Primary consumer: the seed→continuous handoff. Operators (or the Go
     * daemon's preflight) read this to verify the Java seeder is fully
     * caught up before switching, and the Go daemon resumes from exactly
     * these values via the shared ZK state.
     */
    private final class WatermarkEndpoint implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "{\"error\":\"GET required\"}");
                return;
            }
            WatermarkProvider p = watermarkProvider;
            if (p == null) {
                respond(exchange, 503, "{\"error\":\"watermark provider not wired\"}");
                return;
            }
            try {
                com.xogtatech.artio.dr.common.Watermarks w = p.current();
                respond(exchange, 200,
                        "{\"hdfsTxId\":" + w.getLastHdfsTxId() +
                        ",\"hmsEventId\":" + w.getLastHmsEventId() +
                        ",\"updatedAt\":\"" + w.getUpdatedAt() + "\"}");
            } catch (Exception e) {
                respond(exchange, 500, "{\"error\":\"" + escape(e.getMessage()) + "\"}");
            }
        }
    }

    private final class HmsWatermarkEndpoint implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "{\"error\":\"POST required\"}");
                return;
            }
            try {
                String query = exchange.getRequestURI().getQuery();
                Long eventId = null;
                if (query != null) {
                    for (String kv : query.split("&")) {
                        int eq = kv.indexOf('=');
                        if (eq > 0 && kv.substring(0, eq).equals("eventId")) {
                            eventId = Long.parseLong(kv.substring(eq + 1));
                        }
                    }
                }
                if (eventId == null) {
                    respond(exchange, 400, "{\"error\":\"eventId query parameter required\"}");
                    return;
                }
                long stored = hmsWatermarkResetHandler.reset(eventId);
                respond(exchange, 200,
                        "{\"status\":\"ok\",\"hmsEventId\":" + stored +
                        ",\"note\":\"restart the daemon (or HMS stream) to resume from this id\"}");
            } catch (NumberFormatException e) {
                respond(exchange, 400, "{\"error\":\"eventId must be a long\"}");
            } catch (Exception e) {
                log.error("HMS watermark reset failed", e);
                respond(exchange, 500, "{\"error\":\"" + e.getMessage() + "\"}");
            }
        }
    }

    private final class ResignEndpoint implements HttpHandler {
        @Override
        public void handle(HttpExchange ex) throws IOException {
            if (!"POST".equals(ex.getRequestMethod())) {
                respond(ex, 405, "{\"error\":\"method not allowed\"}");
                return;
            }
            try {
                resignHandler.resign();
                respond(ex, 202, "{\"status\":\"resigning\"}");
            } catch (Exception e) {
                log.error("Resign failed", e);
                respond(ex, 500, "{\"error\":\"" + escape(e.getMessage()) + "\"}");
            }
        }
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private static void respond(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String escape(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
