// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A key the daemon does not read is refused by name. Before, a misspelt
 * {@code acidAction} or {@code bindAddress} was dropped and the setting
 * silently stayed at its default.
 */
class StrictDaemonConfigTest {

    private static final String MINIMAL = """
        artio:
          dr:
            primary:
              namenode: hdfs://primary-nn:8020
              hms:      thrift://primary-hms:9083
            dr:
              namenode: hdfs://dr-nn:8020
              hms:      thrift://dr-hms:9083
            zk:
              connect:   zk:2181
              namespace: /artio/dr
            hdfs:
              workDir: /tmp/artio-dr
            delay:
              windowMs: 300000
            correlation:
              windowMs: 5000
            checkpoint:
              intervalEvents: 100
              intervalMs: 1000
            spark:
              windowMs: 1800000
              yarnQueue: artio-dr
            catchup:
              ringBufferMaxEvents: 100000
              flushIntervalMs: 300000
            distcp:
              bandwidthMb: "100"
              mappers: 50
            hms:
              acidAction: SKIP_AND_ALERT
            admin:
              httpPort: 8080
            metrics:
              port: 9090
        """;

    private static DaemonConfig load(String yaml) {
        return DaemonConfig.loadFromYaml(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void theMinimalConfigLoads() {
        assertThat(load(MINIMAL).getAdminBindAddress()).isEqualTo("127.0.0.1");
    }

    @Test
    void aMisspeltKeyIsRefusedByName() {
        assertThatThrownBy(() -> load(MINIMAL.replace("acidAction: SKIP_AND_ALERT",
                "acidAction: SKIP_AND_ALERT\n      acidActoin: FAIL")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("artio.dr.hms.acidActoin");
        assertThatThrownBy(() -> load(MINIMAL.replace("httpPort: 8080", "httpPort: 8080\n      bindAdress: 0.0.0.0")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("artio.dr.admin.bindAdress");
        assertThatThrownBy(() -> load(MINIMAL + "    readiness: {}\n"))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("artio.dr.readiness");
    }

    @Test
    void anInlineAdminTokenIsRefused() {
        // The token comes from a file; a value in the yaml tends to be committed.
        assertThatThrownBy(() -> load(MINIMAL.replace("httpPort: 8080", "httpPort: 8080\n      token: abc")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("artio.dr.admin.token");
    }

    @Test
    void aDisabledAuditBlockMayKeepItsSettingsButNotATypo() {
        String audit = "    audit:\n      enabled: false\n      jdbcUrl: jdbc:postgresql://db/audit\n";
        assertThat(load(MINIMAL + audit)).isNotNull();
        assertThatThrownBy(() -> load(MINIMAL + audit + "      jdbcUrll: x\n"))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("artio.dr.audit.jdbcUrll");
    }

    @Test
    void theAdminApiOffLoopbackNeedsTlsAndAuthentication() {
        assertThatThrownBy(() -> load(MINIMAL.replace("httpPort: 8080", "httpPort: 8080\n      bindAddress: 0.0.0.0")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("not a loopback address");
    }

    @Test
    void sparkPartitionConcurrencyIsRead() {
        // Documented in the deployment example; it used to be ignored (fixed at 4).
        assertThat(load(MINIMAL).getPartitionConcurrency()).isEqualTo(4);
        assertThat(load(MINIMAL.replace("yarnQueue: artio-dr", "yarnQueue: artio-dr\n      partitionConcurrency: 8"))
                .getPartitionConcurrency()).isEqualTo(8);
        assertThatThrownBy(() -> load(MINIMAL.replace("yarnQueue: artio-dr",
                "yarnQueue: artio-dr\n      partitionConcurrency: 0")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("spark.partitionConcurrency");
    }

    @Test
    void theMetricsEndpointDefaultsToLoopback() {
        assertThat(load(MINIMAL).getMetricsBindAddress()).isEqualTo("127.0.0.1");
        assertThat(load(MINIMAL).getMetricsToken()).isNull();
        assertThat(load(MINIMAL).getMetricsTls()).isNull();
    }

    @Test
    void theMetricsEndpointOffLoopbackNeedsTlsAndAuthentication() throws Exception {
        assertThatThrownBy(() -> load(MINIMAL.replace("port: 9090", "port: 9090\n      bindAddress: 0.0.0.0")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("metrics.bindAddress 0.0.0.0 is not a loopback address");
        // The environment's bind address is held to the same rule.
        assertThatThrownBy(() -> load(MINIMAL, Map.of("ARTIO_DR_METRICS_BIND", "0.0.0.0")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("metrics.bindAddress 0.0.0.0");
        // A token alone, without TLS, is not enough off loopback.
        Path token = secretFile("metrics-token", "scrape-token");
        assertThatThrownBy(() -> load(MINIMAL.replace("port: 9090",
                "port: 9090\n      bindAddress: 0.0.0.0\n      tokenFile: " + token)))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("not a loopback address");
        // A trust store without a key store is not TLS.
        assertThatThrownBy(() -> load(MINIMAL.replace("port: 9090",
                "port: 9090\n      tls:\n        trustStore: /etc/artio-dr/ca.p12")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("metrics.tls needs keyStore");
    }

    @Test
    void theMetricsTokenComesFromAFile() throws Exception {
        Path token = secretFile("metrics-token", "scrape-token");
        assertThat(load(MINIMAL.replace("port: 9090", "port: 9090\n      tokenFile: " + token))
                .getMetricsToken()).isEqualTo("scrape-token");
        assertThat(load(MINIMAL, Map.of("ARTIO_DR_METRICS_TOKEN_FILE", token.toString()))
                .getMetricsToken()).isEqualTo("scrape-token");
        // Never inline, and never the plain variable without the opt-in.
        assertThatThrownBy(() -> load(MINIMAL.replace("port: 9090", "port: 9090\n      token: abc")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("artio.dr.metrics.token");
        assertThatThrownBy(() -> load(MINIMAL, Map.of("ARTIO_DR_METRICS_TOKEN", "abc")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("ARTIO_DR_METRICS_TOKEN_FILE");
    }

    @Test
    void offLoopbackMetricsWithTlsAndATokenLoad() throws Exception {
        Path token = secretFile("metrics-token", "scrape-token");
        DaemonConfig config = load(MINIMAL.replace("port: 9090", "port: 9090\n      bindAddress: 0.0.0.0"
                + "\n      tokenFile: " + token + "\n      tls:\n        keyStore: /etc/artio-dr/metrics.p12"));
        assertThat(config.getMetricsBindAddress()).isEqualTo("0.0.0.0");
        assertThat(config.getMetricsTls().keyStore()).hasToString("/etc/artio-dr/metrics.p12");
        assertThat(config.getMetricsTls().mutual()).isFalse();
    }

    /**
     * Every Java engine config shipped in the repository (artio-dr.yaml,
     * artio-dr-*.yaml and their .example forms under docker/ and
     * artio-dr-deploy/config/) loads strictly, so the examples an operator
     * copies are the ones the daemon accepts. The Go daemon's artio-drd*.yaml
     * files are loaded by its TestShippedDaemonConfigsLoadStrictly.
     */
    @Test
    void everyShippedJavaConfigLoadsStrictly() throws Exception {
        Path root = Paths.get("..").toAbsolutePath().normalize();
        java.util.List<Path> configs = new java.util.ArrayList<>();
        for (String dir : new String[] {"docker", "artio-dr-deploy/config"}) {
            try (java.util.stream.Stream<Path> files = Files.walk(root.resolve(dir))) {
                files.filter(Files::isRegularFile)
                        .filter(p -> SHIPPED_JAVA_CONFIG.matcher(p.getFileName().toString()).matches())
                        .forEach(configs::add);
            }
        }
        // Fail closed: a walk that found nothing has proved nothing.
        assertThat(configs).as("shipped Java configs").hasSizeGreaterThanOrEqualTo(3)
                .contains(root.resolve("artio-dr-deploy/config/artio-dr.yaml.example"));
        // ${ARTIO_DR_DB_PASSWORD} in audit.password is read from this file.
        Map<String, String> env = Map.of("ARTIO_DR_DB_PASSWORD_FILE",
                secretFile("db-password", "not-a-real-password").toString());
        for (Path config : configs) {
            try (java.io.InputStream in = Files.newInputStream(config)) {
                assertThat(DaemonConfig.loadFromYaml(in, env)).as(config.toString()).isNotNull();
            } catch (ConfigValidationException e) {
                throw new AssertionError(root.relativize(config) + ": " + e.getMessage(), e);
            }
        }
    }

    private static final java.util.regex.Pattern SHIPPED_JAVA_CONFIG =
            java.util.regex.Pattern.compile("artio-dr(-[A-Za-z0-9-]+)?\\.yaml(\\.example)?");

    @TempDir
    Path tmp;

    private Path secretFile(String name, String content) throws Exception {
        Path file = tmp.resolve(name);
        Files.writeString(file, content);
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        return file;
    }

    private static DaemonConfig load(String yaml, Map<String, String> env) {
        return DaemonConfig.loadFromYaml(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)), env);
    }
}
