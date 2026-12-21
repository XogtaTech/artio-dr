// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.metrics;

import com.sun.net.httpserver.Authenticator;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;
import com.xogtatech.artio.dr.security.ListenerSecurity;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.exporter.HTTPServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * The Prometheus scrape endpoint ({@code /metrics}), under the same rule as
 * the admin API: it binds loopback by default, and off loopback it refuses to
 * start unless it serves TLS (a PKCS#12 key store) and authenticates the
 * scraper, with a bearer token or a client certificate checked against a
 * trust store (mutual TLS). With a token set, every scrape must present it,
 * on loopback too. The token is compared in constant time.
 */
public final class MetricsHttpServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MetricsHttpServer.class);

    private final int                       port;
    private final CollectorRegistry         registry;
    private final String                    bindAddress;
    private final byte[]                    token;   // null: no bearer token required
    private final ListenerSecurity.Tls      tls;     // null: plain http (loopback only)
    private HTTPServer                      server;

    /** A loopback-only, unauthenticated endpoint. */
    public MetricsHttpServer(int port, CollectorRegistry registry) {
        this(port, registry, null, null, null);
    }

    /**
     * @param bindAddress null or blank binds loopback
     * @param token       bearer token every scrape must present; null or blank for none
     * @param tls         null serves plain http, which {@link #start()} accepts only on loopback
     */
    public MetricsHttpServer(int port, CollectorRegistry registry, String bindAddress, String token,
                             ListenerSecurity.Tls tls) {
        this.port        = port;
        this.registry    = registry;
        this.bindAddress = (bindAddress == null || bindAddress.isBlank()) ? "127.0.0.1" : bindAddress.trim();
        this.token       = (token == null || token.isBlank()) ? null : token.trim().getBytes(StandardCharsets.UTF_8);
        this.tls         = tls;
    }

    /** The rule the config loader and {@link #start()} both apply. Null when acceptable. */
    public static String exposureProblem(String bindAddress, boolean tokenSet, ListenerSecurity.Tls tls) {
        return ListenerSecurity.exposureProblem("metrics", "the Prometheus metrics endpoint",
                "ARTIO_DR_METRICS_TOKEN_FILE", bindAddress, tokenSet, tls);
    }

    public synchronized void start() throws IOException {
        if (server != null) return;
        String problem = exposureProblem(bindAddress, token != null, tls);
        if (problem != null) {
            throw new IllegalStateException("refusing to start the metrics endpoint: " + problem);
        }
        HTTPServer.Builder builder = new HTTPServer.Builder()
                .withInetSocketAddress(new InetSocketAddress(bindAddress, port))
                .withRegistry(registry)
                .withDaemonThreads(true);
        if (tls != null) {
            builder.withHttpsConfigurator(ListenerSecurity.configurator(tls, "metrics"));
        }
        if (token != null) {
            builder.withAuthenticator(new BearerAuthenticator(token));
        }
        server = builder.build();
        log.info("Prometheus metrics endpoint listening on {}://{}:{}/metrics ({})",
                tls == null ? "http" : "https", bindAddress, server.getPort(),
                token != null ? "bearer token required"
                        : tls != null && tls.mutual() ? "client certificate required" : "loopback only");
    }

    /** The bound port; valid after start(). Port 0 resolves to the actual one. */
    public synchronized int getPort() {
        return server == null ? -1 : server.getPort();
    }

    @Override
    public synchronized void close() {
        if (server == null) return;
        server.close();
        server = null;
    }

    /** Admits a request whose Authorization header carries the bearer token. */
    private static final class BearerAuthenticator extends Authenticator {
        private final byte[] token;

        private BearerAuthenticator(byte[] token) {
            this.token = token;
        }

        @Override
        public Result authenticate(HttpExchange exchange) {
            if (ListenerSecurity.bearerMatches(exchange.getRequestHeaders().getFirst("Authorization"), token)) {
                return new Success(new HttpPrincipal("scraper", "artio-dr-metrics"));
            }
            exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer realm=\"artio-dr-metrics\"");
            return new Failure(401);
        }
    }
}
