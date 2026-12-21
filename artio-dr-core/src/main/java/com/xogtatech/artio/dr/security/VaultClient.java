// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Minimal HashiCorp Vault client for credential resolution at daemon
 * startup. Deliberately dependency-free (java.net.http + Jackson, both
 * already on the classpath) — no Vault SDK.
 *
 * <p>Supported auth methods:
 * <ul>
 *   <li><b>APPROLE</b> — role_id and secret_id read from files (the
 *       standard Vault-Agent / CI injection pattern; file contents are
 *       trimmed). Login yields a client token whose TTL drives renewal.</li>
 *   <li><b>TOKEN</b> — a pre-issued token read from a file (dev, or
 *       Vault-Agent-managed sink file).</li>
 * </ul>
 *
 * <p><b>Token lifecycle:</b> a daemon thread renews the token
 * ({@code auth/token/renew-self}) at two-thirds of its TTL, mirroring the
 * {@code KerberosLogin} pattern. Renewal failures are logged and retried —
 * never fatal while the current token remains valid.
 *
 * <p><b>Reads:</b> {@link #readField} GETs {@code <addr>/v1/<path>} and
 * extracts a field. Both KV v2 ({@code data.data.<field>}) and KV v1 /
 * generic ({@code data.<field>}) response shapes are handled, so operators
 * supply the full API path including any {@code data/} segment for KV v2
 * (e.g. {@code secret/data/artio-dr/s3-backup}) — no mount-type guessing.
 * Responses are cached per path for the life of the resolution pass.
 *
 * <p><b>Namespace:</b> Vault Enterprise namespaces via the
 * {@code X-Vault-Namespace} header when configured.
 */
public final class VaultClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(VaultClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final String addr;
    private final String namespace;      // nullable
    private final HttpClient http;
    private final ScheduledExecutorService renewer;
    private final Map<String, JsonNode> pathCache = new ConcurrentHashMap<>();

    private volatile String token;

    private VaultClient(String addr, String namespace, HttpClient http,
                        String token, long ttlSeconds) {
        this.addr      = addr.endsWith("/") ? addr.substring(0, addr.length() - 1) : addr;
        this.namespace = namespace;
        this.http      = http;
        this.token     = token;

        if (ttlSeconds > 0) {
            long periodSec = Math.max(60, ttlSeconds * 2 / 3);
            renewer = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "artio-dr-vault-renew");
                t.setDaemon(true);
                return t;
            });
            renewer.scheduleWithFixedDelay(this::renewSelf, periodSec, periodSec, TimeUnit.SECONDS);
            log.info("Vault token renewal scheduled every {}s (ttl={}s)", periodSec, ttlSeconds);
        } else {
            renewer = null;   // non-renewable / unknown TTL (root or agent-managed token)
        }
    }

    // ── Construction ────────────────────────────────────────────────────────

    /**
     * @param addr         Vault address, e.g. https://vault.example.com:8200
     * @param namespace    Vault Enterprise namespace, or null
     * @param authMethod   APPROLE | TOKEN
     * @param roleIdFile   AppRole role_id file (APPROLE)
     * @param secretIdFile AppRole secret_id file (APPROLE)
     * @param tokenFile    token file (TOKEN)
     */
    public static VaultClient connect(String addr, String namespace, String authMethod,
                                      String roleIdFile, String secretIdFile,
                                      String tokenFile) throws IOException {
        Objects.requireNonNull(addr, "vault.addr");
        // Vault hands out the credentials the rest of the config resolves
        // to: https only. The JDK client verifies the certificate and host,
        // and follows no redirect (Redirect.NEVER, its default).
        try {
            LinkPolicy.check("vault.addr", addr);
        } catch (IllegalArgumentException e) {
            throw new IOException(e.getMessage(), e);
        }
        // The JDK client takes its proxy from the JVM's properties, never the
        // environment: map HTTPS_PROXY/NO_PROXY onto them first (once per
        // process; an explicit -D wins). TLS stays end to end with Vault.
        try {
            com.xogtatech.artio.dr.common.ProxyEnvironment.applyToSystemProperties();
        } catch (IllegalArgumentException e) {
            throw new IOException(e.getMessage(), e);
        }
        HttpClient http = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofSeconds(15))
                .build();

        String method = authMethod == null ? "APPROLE" : authMethod.trim().toUpperCase();
        switch (method) {
            case "APPROLE": {
                String roleId   = readTrimmed(roleIdFile,   "vault.roleIdFile");
                String secretId = readTrimmed(secretIdFile, "vault.secretIdFile");
                String body = JSON.createObjectNode()
                        .put("role_id", roleId)
                        .put("secret_id", secretId)
                        .toString();
                JsonNode resp = post(http, addr, namespace, null,
                        "auth/approle/login", body);
                JsonNode auth = resp.path("auth");
                String clientToken = auth.path("client_token").asText(null);
                long ttl = auth.path("lease_duration").asLong(0);
                if (clientToken == null || clientToken.isEmpty()) {
                    throw new IOException("Vault AppRole login returned no client_token");
                }
                log.info("Vault AppRole login OK ({}), token ttl={}s", addr, ttl);
                return new VaultClient(addr, namespace, http, clientToken, ttl);
            }
            case "TOKEN": {
                String tok = readTrimmed(tokenFile, "vault.tokenFile");
                log.info("Vault TOKEN auth configured ({})", addr);
                // TTL unknown for external tokens; if it's Vault-Agent-managed
                // the agent renews it, so we don't.
                return new VaultClient(addr, namespace, http, tok, 0);
            }
            default:
                throw new IOException("Unsupported vault.authMethod '" + method +
                                      "' (APPROLE | TOKEN)");
        }
    }

    private static String readTrimmed(String file, String what) throws IOException {
        if (file == null || file.isBlank()) {
            throw new IOException(what + " is required for the selected Vault auth method");
        }
        return Files.readString(Path.of(file), StandardCharsets.UTF_8).trim();
    }

    // ── Reads ───────────────────────────────────────────────────────────────

    /**
     * Read one field from a secret. {@code path} is the full API path after
     * {@code /v1/} (include {@code data/} for KV v2). Throws with a precise
     * message when the path or field is absent — a misresolved credential
     * must fail daemon startup, never limp into runtime.
     */
    public String readField(String path, String field) throws IOException {
        JsonNode secret = pathCache.computeIfAbsent(path, p -> {
            try {
                return get(p);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        // KV v2 wraps payload in data.data; KV v1/generic in data.
        JsonNode data = secret.path("data");
        JsonNode inner = data.has("data") && data.path("data").isObject()
                ? data.path("data") : data;
        JsonNode v = inner.path(field);
        if (v.isMissingNode() || v.isNull()) {
            throw new IOException("Vault path '" + path + "' has no field '" + field +
                    "' (available: " + iterToString(inner.fieldNames()) + ")");
        }
        return v.asText();
    }

    private JsonNode get(String path) throws IOException {
        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create(addr + "/v1/" + path))
                .timeout(Duration.ofSeconds(30))
                .header("X-Vault-Token", token)
                .GET();
        if (namespace != null && !namespace.isBlank()) {
            rb.header("X-Vault-Namespace", namespace);
        }
        try {
            HttpResponse<String> resp = http.send(rb.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 404) {
                throw new IOException("Vault path not found: " + path);
            }
            if (resp.statusCode() != 200) {
                throw new IOException("Vault read failed for '" + path + "': HTTP " +
                        resp.statusCode() + " " + resp.body());
            }
            return JSON.readTree(resp.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted reading Vault path " + path, e);
        }
    }

    private static JsonNode post(HttpClient http, String addr, String namespace,
                                 String token, String path, String body) throws IOException {
        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create((addr.endsWith("/") ? addr.substring(0, addr.length() - 1) : addr)
                        + "/v1/" + path))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (token != null)     rb.header("X-Vault-Token", token);
        if (namespace != null && !namespace.isBlank()) rb.header("X-Vault-Namespace", namespace);
        try {
            HttpResponse<String> resp = http.send(rb.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                throw new IOException("Vault POST " + path + " failed: HTTP " +
                        resp.statusCode() + " " + resp.body());
            }
            return JSON.readTree(resp.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted POSTing to Vault " + path, e);
        }
    }

    private void renewSelf() {
        try {
            post(http, addr, namespace, token, "auth/token/renew-self", "{}");
            log.debug("Vault token renewed");
        } catch (Exception e) {
            log.warn("Vault token renewal failed (will retry): {}", e.getMessage());
        }
    }

    private static String iterToString(java.util.Iterator<String> it) {
        StringBuilder sb = new StringBuilder();
        while (it.hasNext()) {
            if (sb.length() > 0) sb.append(", ");
            sb.append(it.next());
        }
        return sb.toString();
    }

    @Override
    public void close() {
        if (renewer != null) renewer.shutdownNow();
        pathCache.clear();
        token = null;
    }
}
