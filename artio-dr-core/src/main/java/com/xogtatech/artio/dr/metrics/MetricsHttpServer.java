/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.metrics;

import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.exporter.HTTPServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Wrapper around Prometheus's built-in {@link HTTPServer} that binds to the
 * configured {@code metrics.port}. Exposes the standard {@code /metrics}
 * endpoint scraped by Prometheus.
 *
 * <p>Bind address is {@code 0.0.0.0} by default — operators scoped via network
 * policy or firewall, not via bind interface. This matches how the admin HTTP
 * server is already deployed.
 */
public final class MetricsHttpServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MetricsHttpServer.class);

    private final int               port;
    private final CollectorRegistry registry;
    private HTTPServer              server;

    public MetricsHttpServer(int port, CollectorRegistry registry) {
        this.port     = port;
        this.registry = registry;
    }

    public synchronized void start() throws IOException {
        if (server != null) return;
        server = new HTTPServer.Builder()
                .withPort(port)
                .withRegistry(registry)
                .withDaemonThreads(true)
                .build();
        log.info("Prometheus metrics endpoint listening on :{}  (/metrics)", port);
    }

    @Override
    public synchronized void close() {
        if (server == null) return;
        server.close();
        server = null;
    }
}
