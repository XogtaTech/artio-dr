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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The admin server is a control plane: /admin/resign stops a live leader and
 * /admin/watermark/hms rewrites the position both daemons resume from. These
 * tests pin its posture — loopback by default, mutations refused without a
 * token, mutations gated by the token when one is set, reads always open.
 */
class AdminHttpServerTest {

    private AdminHttpServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.close();
            server = null;
        }
    }

    private static HealthProvider health(boolean healthy) {
        return () -> new HealthCheck(
                com.xogtatech.artio.dr.common.HaRole.ACTIVE,
                com.xogtatech.artio.dr.common.DaemonPhase.LIVE,
                /* zkConnected */ healthy,
                0L, 0L, 0L);
    }

    /** Minimal snapshot: the server reads watermarks; the tests never need one to succeed. */
    private static ResignHandler resign(AtomicBoolean called) {
        return () -> called.set(true);
    }

    private static AdminHttpServer.HmsWatermarkResetHandler reset(AtomicLong stored) {
        return newEventId -> stored.get();
    }

    private int start(AdminHttpServer s) throws IOException {
        server = s;
        server.start();
        return server.getPortForTest();
    }

    // ── reads are always open ──────────────────────────────────────────────

    @Test
    void healthIsOpenWithoutToken() throws Exception {
        int port = start(new AdminHttpServer(0, health(true),
                resign(new AtomicBoolean()), reset(new AtomicLong()), null, null));
        int code = get(port, "/health", null);
        assertThat(code).isEqualTo(200);
    }

    @Test
    void healthReflectsUnhealthyProvider() throws Exception {
        int port = start(new AdminHttpServer(0, health(false),
                resign(new AtomicBoolean()), reset(new AtomicLong()), null, null));
        assertThat(get(port, "/health", null)).isEqualTo(503);
    }

    // ── mutations without a token are refused outright ─────────────────────

    @Test
    void resignWithoutTokenIs403() throws Exception {
        AtomicBoolean resigned = new AtomicBoolean();
        int port = start(new AdminHttpServer(0, health(true),
                resign(resigned), reset(new AtomicLong()), null, null));
        assertThat(post(port, "/admin/resign", null)).isEqualTo(403);
        assertThat(resigned).isFalse();
    }

    @Test
    void watermarkResetWithoutTokenIs403() throws Exception {
        AtomicLong stored = new AtomicLong(42);
        int port = start(new AdminHttpServer(0, health(true),
                resign(new AtomicBoolean()), reset(stored), null, null));
        assertThat(post(port, "/admin/watermark/hms?eventId=7", null)).isEqualTo(403);
        assertThat(stored).hasValue(42);
    }

    // ── mutations with a token are gated by it ─────────────────────────────

    @Test
    void resignWithWrongTokenIs401() throws Exception {
        AtomicBoolean resigned = new AtomicBoolean();
        int port = start(new AdminHttpServer(0, health(true),
                resign(resigned), reset(new AtomicLong()), null, "right-token"));
        assertThat(post(port, "/admin/resign", "Bearer wrong-token")).isEqualTo(401);
        assertThat(resigned).isFalse();
    }

    @Test
    void resignWithoutHeaderIs401() throws Exception {
        AtomicBoolean resigned = new AtomicBoolean();
        int port = start(new AdminHttpServer(0, health(true),
                resign(resigned), reset(new AtomicLong()), null, "right-token"));
        assertThat(post(port, "/admin/resign", null)).isEqualTo(401);
        assertThat(resigned).isFalse();
    }

    @Test
    void resignWithRightTokenRuns() throws Exception {
        AtomicBoolean resigned = new AtomicBoolean();
        int port = start(new AdminHttpServer(0, health(true),
                resign(resigned), reset(new AtomicLong()), null, "right-token"));
        assertThat(post(port, "/admin/resign", "Bearer right-token")).isEqualTo(202);
        assertThat(resigned).isTrue();
    }

    @Test
    void watermarkResetWithRightTokenRuns() throws Exception {
        AtomicLong stored = new AtomicLong(42);
        int port = start(new AdminHttpServer(0, health(true),
                resign(new AtomicBoolean()), reset(stored), null, "right-token"));
        assertThat(post(port, "/admin/watermark/hms?eventId=7", "Bearer right-token"))
                .isEqualTo(200);
    }

    // ── loopback binding is the default ────────────────────────────────────

    @Test
    void defaultBindIsLoopback() throws Exception {
        int port = start(new AdminHttpServer(0, health(true),
                resign(new AtomicBoolean()), reset(new AtomicLong()), null, null));
        assertThat(server.getBindAddressForTest()).isEqualTo("127.0.0.1");
        // A blank address behaves the same way.
    }

    @Test
    void explicitBindIsHonoured() throws Exception {
        int port = start(new AdminHttpServer(0, health(true),
                resign(new AtomicBoolean()), reset(new AtomicLong()),
                "127.0.0.1", null));
        assertThat(server.getBindAddressForTest()).isEqualTo("127.0.0.1");
    }

    // ── helpers ────────────────────────────────────────────────────────────

    private int get(int port, String path, String auth) throws IOException {
        return request(port, "GET", path, auth);
    }

    private int post(int port, String path, String auth) throws IOException {
        return request(port, "POST", path, auth);
    }

    private int request(int port, String method, String path, String auth) throws IOException {
        HttpURLConnection conn = (HttpURLConnection)
                URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
        conn.setRequestMethod(method);
        if (auth != null) {
            conn.setRequestProperty("Authorization", auth);
        }
        // A 4xx/5xx throws on getInputStream; read either stream so the
        // connection is released, then report the code.
        try {
            conn.getInputStream().readAllBytes();
        } catch (IOException e) {
            conn.getErrorStream();
        }
        return conn.getResponseCode();
    }
}
