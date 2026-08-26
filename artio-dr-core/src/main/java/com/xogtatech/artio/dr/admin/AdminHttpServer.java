/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.admin;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.xogtatech.artio.dr.common.JsonMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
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
 * <p>Not exposed publicly — bind to localhost or a management interface only.
 * There is no built-in auth; protect with network isolation.
 */
public final class AdminHttpServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AdminHttpServer.class);
    private static final ObjectMapper JSON = JsonMapper.instance();

    private final int port;
    private final HealthProvider healthProvider;
    private final ResignHandler resignHandler;
    private final HmsWatermarkResetHandler hmsWatermarkResetHandler;   // nullable
    private HttpServer server;

    public AdminHttpServer(int port, HealthProvider healthProvider, ResignHandler resignHandler) {
        this(port, healthProvider, resignHandler, null);
    }

    public AdminHttpServer(int port, HealthProvider healthProvider, ResignHandler resignHandler,
                           HmsWatermarkResetHandler hmsWatermarkResetHandler) {
        this.port = port;
        this.healthProvider = Objects.requireNonNull(healthProvider, "healthProvider");
        this.resignHandler  = Objects.requireNonNull(resignHandler,  "resignHandler");
        this.hmsWatermarkResetHandler = hmsWatermarkResetHandler;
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
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/health",       new HealthEndpoint());
        server.createContext("/admin/resign", new ResignEndpoint());
        if (hmsWatermarkResetHandler != null) {
            server.createContext("/admin/watermark/hms", new HmsWatermarkEndpoint());
        }
        server.createContext("/admin/watermark", new WatermarkEndpoint());
        server.setExecutor(Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "artio-dr-admin");
            t.setDaemon(true);
            return t;
        }));
        server.start();
        log.info("Admin HTTP server listening on port {}", port);
    }

    @Override
    public void close() {
        if (server != null) {
            server.stop(0);
            log.info("Admin HTTP server stopped");
        }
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
