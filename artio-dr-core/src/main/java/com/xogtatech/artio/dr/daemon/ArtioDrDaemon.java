// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/**
 * Main entry point for the Artio DR daemon.
 *
 * <p>Usage:
 * <pre>
 *   java -jar artio-dr-core-0.1.0-all.jar /etc/artio-dr/artio-dr.yaml
 * </pre>
 *
 * <p>The daemon runs until it receives SIGTERM or SIGINT, at which point it
 * shuts down gracefully via the registered shutdown hook.
 *
 * <p>Exit codes:
 * <ul>
 *     <li>{@code 0} — graceful shutdown
 *     <li>{@code 1} — configuration error
 *     <li>{@code 2} — startup failure (ZK unreachable, state store corrupted, etc.)
 * </ul>
 */
public final class ArtioDrDaemon {

    private static final Logger log = LoggerFactory.getLogger(ArtioDrDaemon.class);

    private ArtioDrDaemon() {}

    public static void main(String[] args) {
        // -allow-env-secrets / -require-secret-files may stand anywhere; what
        // is left is the config path.
        boolean allowEnvSecrets = false;
        boolean requireSecretFiles = false;
        java.util.List<String> rest = new java.util.ArrayList<>();
        for (String a : args) {
            String name = a.replaceFirst("^--?", "");
            if (a.startsWith("-") && name.equals(com.xogtatech.artio.dr.security.SecretEnv.ALLOW_FLAG)) {
                allowEnvSecrets = true;
            } else if (a.startsWith("-") && name.equals(com.xogtatech.artio.dr.security.SecretEnv.REQUIRE_FLAG)) {
                requireSecretFiles = true;
            } else {
                rest.add(a);
            }
        }
        if (rest.size() != 1) {
            System.err.println("Usage: artio-dr [-allow-env-secrets] <config.yaml>");
            System.exit(1);
        }
        com.xogtatech.artio.dr.security.SecretEnv.setFlags(allowEnvSecrets, requireSecretFiles);

        // Before anything reaches the network: HTTPS_PROXY/NO_PROXY become
        // the JVM's proxy properties (an explicit -D wins), a malformed value
        // stops the daemon naming the variable, and a proxy in use is said
        // once. The JVM daemon keeps no run evidence, so the proxy is recorded
        // as a structured log line (proxy=host:port, or proxy=none).
        try {
            com.xogtatech.artio.dr.common.ProxyEnvironment.Mapping proxy =
                    com.xogtatech.artio.dr.common.ProxyEnvironment.applyToSystemProperties();
            proxy.warnings().forEach(w -> log.warn("Proxy: {}", w));
            proxy.summary().ifPresent(s -> log.warn("Proxy: {}", s));
            log.info("event=proxy proxy={}", proxy.proxy()
                    .map(com.xogtatech.artio.dr.common.ProxyEnvironment.Proxy::hostPort).orElse("none"));
        } catch (IllegalArgumentException e) {
            System.err.println("Proxy configuration error: " + e.getMessage());
            System.exit(1);
            return;
        }

        DaemonConfig config;
        try {
            config = DaemonConfig.loadFromYaml(Path.of(rest.get(0)));
        } catch (ConfigValidationException e) {
            System.err.println("Config validation error: " + e.getMessage());
            System.exit(1);
            return;
        } catch (Exception e) {
            System.err.println("Failed to load config: " + e.getMessage());
            e.printStackTrace(System.err);
            System.exit(1);
            return;
        }

        CountDownLatch shutdown = new CountDownLatch(1);
        DaemonLifecycle lifecycle = new DaemonLifecycle(config);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown signal received");
            try {
                lifecycle.close();
            } finally {
                shutdown.countDown();
            }
        }, "artio-dr-shutdown"));

        try {
            lifecycle.start();
        } catch (Exception e) {
            log.error("Daemon startup failed", e);
            try { lifecycle.close(); } catch (Exception ignore) {}
            System.exit(2);
            return;
        }

        try {
            shutdown.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
