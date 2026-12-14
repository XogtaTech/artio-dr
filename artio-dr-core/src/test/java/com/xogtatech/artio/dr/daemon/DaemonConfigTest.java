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
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DaemonConfigTest {

    private static final String MINIMAL_YAML = """
        artio:
          dr:
            primary:
              namenode: hdfs://primary-nn:8020
              hms:      thrift://primary-hms:9083
            dr:
              namenode: hdfs://dr-nn:8020
              hms:      thrift://dr-hms:9083
            zk:
              connect: zk1:2181,zk2:2181
              namespace: /artio/dr
            hdfs:
              workDir: /artio-dr
            delay:
              windowMs: 300000
            correlation:
              windowMs: 5000
            checkpoint:
              intervalEvents: 100
              intervalMs: 1000
            spark:
              windowMs: 1800000
              yarnQueue: artio_dr
              maxExecutors: 50
              bandwidthMbPerExecutor: 50
            catchup:
              ringBufferMaxEvents: 100000
              flushIntervalMs: 300000
              maxBufferTxIds: 333333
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

    @Test
    void loadsMinimalConfig() {
        DaemonConfig cfg = DaemonConfig.loadFromYaml(
                new ByteArrayInputStream(MINIMAL_YAML.getBytes(StandardCharsets.UTF_8)));

        assertThat(cfg.getPrimaryNameNodeUri()).isEqualTo("hdfs://primary-nn:8020");
        assertThat(cfg.getDrHmsUri()).isEqualTo("thrift://dr-hms:9083");
        assertThat(cfg.getZkNamespace()).isEqualTo("/artio/dr");
        assertThat(cfg.getDelayWindowMs()).isEqualTo(300_000L);
        assertThat(cfg.getSparkJobWindowMs()).isEqualTo(1_800_000L);
        assertThat(cfg.getAcidAction()).isEqualTo(DaemonConfig.AcidAction.SKIP_AND_ALERT);
        assertThat(cfg.getCatchupMaxBufferTxIds()).isEqualTo(333_333L);
    }

    @Test
    void delayWindowOverridesAppliedByDatabase() {
        // Text block strips 8 spaces of common indentation: `delay:` ends up
        // at 4 spaces, its keys at 6. Match that exactly.
        String yaml = MINIMAL_YAML.replace(
            "    delay:\n      windowMs: 300000",
            "    delay:\n      windowMs: 300000\n" +
            "      overrides:\n" +
            "        ingest_db: 120000\n" +
            "        warehouse: 600000");

        DaemonConfig cfg = DaemonConfig.loadFromYaml(
                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));

        assertThat(cfg.delayWindowForDatabase("ingest_db")).isEqualTo(120_000L);
        assertThat(cfg.delayWindowForDatabase("warehouse")).isEqualTo(600_000L);
        assertThat(cfg.delayWindowForDatabase("other_db")).isEqualTo(300_000L);
    }

    @Test
    void missingPrimarySectionFailsFast() {
        String broken = MINIMAL_YAML.replaceFirst(
                "primary:[\\s\\S]*?hms:\\s+thrift://primary-hms:9083", "");
        assertThatThrownBy(() -> DaemonConfig.loadFromYaml(
                new ByteArrayInputStream(broken.getBytes(StandardCharsets.UTF_8))))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("primary");
    }

    @Test
    void emptyConfigFailsFast() {
        assertThatThrownBy(() -> DaemonConfig.loadFromYaml(
                new ByteArrayInputStream(new byte[0])))
                .isInstanceOf(ConfigValidationException.class);
    }

    private static DaemonConfig withAudit(String block) {
        String yaml = MINIMAL_YAML.replace(
            "    metrics:\n      port: 9090",
            "    metrics:\n      port: 9090\n" + block);
        return DaemonConfig.loadFromYaml(
                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void auditIsDisabledWhenAbsent() {
        DaemonConfig cfg = DaemonConfig.loadFromYaml(
                new ByteArrayInputStream(MINIMAL_YAML.getBytes(StandardCharsets.UTF_8)));
        assertThat(cfg.getAuditConfig().enabled).isFalse();
    }

    @Test
    void auditBlockIsParsed() {
        DaemonConfig cfg = withAudit(
            "    audit:\n" +
            "      enabled: true\n" +
            "      mode: SEPARATE\n" +
            "      jdbcUrl: jdbc:postgresql://db:5432/meta?currentSchema=artio_dr\n" +
            "      username: artio_dr_user\n" +
            "      password: secret\n" +
            "      driverClasspath:\n" +
            "        - /opt/drivers/postgresql.jar\n" +
            "      schema: audit_schema\n" +
            "      poolSize: 3\n" +
            "      borrowTimeoutMs: 7000\n" +
            "      queueCapacity: 500\n" +
            "      flushMaxRows: 50\n" +
            "      flushIntervalMs: 250\n" +
            "      inlineFailureThreshold: 9\n" +
            "      spill:\n" +
            "        enabled: true\n" +
            "        dir: /artio-dr/audit-spill\n");
        com.xogtatech.artio.dr.audit.AuditConfig audit = cfg.getAuditConfig();
        assertThat(audit.enabled).isTrue();
        assertThat(audit.mode).isEqualTo(com.xogtatech.artio.dr.audit.AuditConfig.Mode.SEPARATE);
        assertThat(audit.jdbcUrl).isEqualTo("jdbc:postgresql://db:5432/meta?currentSchema=artio_dr");
        assertThat(audit.username).isEqualTo("artio_dr_user");
        assertThat(audit.driverClasspath).containsExactly("/opt/drivers/postgresql.jar");
        assertThat(audit.schema).isEqualTo("audit_schema");
        assertThat(audit.poolSize).isEqualTo(3);
        assertThat(audit.borrowTimeoutMs).isEqualTo(7000L);
        assertThat(audit.queueCapacity).isEqualTo(500);
        assertThat(audit.flushMaxRows).isEqualTo(50);
        assertThat(audit.flushIntervalMs).isEqualTo(250L);
        assertThat(audit.inlineFailureThreshold).isEqualTo(9);
        assertThat(audit.spillEnabled).isTrue();
        assertThat(audit.spillDir).isEqualTo("/artio-dr/audit-spill");
    }

    @Test
    void auditEnabledFalseStaysDisabled() {
        assertThat(withAudit("    audit:\n      enabled: false\n      jdbcUrl: jdbc:x\n")
                .getAuditConfig().enabled).isFalse();
    }

    @Test
    void enabledAuditWithoutJdbcUrlFailsFast() {
        assertThatThrownBy(() -> withAudit("    audit:\n      enabled: true\n"))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("jdbcUrl");
    }

    @Test
    void separateModeWithoutDriverClasspathFailsFast() {
        assertThatThrownBy(() -> withAudit(
                "    audit:\n      enabled: true\n      mode: SEPARATE\n      jdbcUrl: jdbc:x\n"))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("driverClasspath");
    }

    @TempDir
    Path tmp;

    private static Map<String, Object> auditWithPassword(String password) {
        return Map.of("enabled", true, "mode", "SHARED_WITH_HMS",
                "jdbcUrl", "jdbc:postgresql://db:5432/artio_dr", "username", "hive",
                "password", password);
    }

    @Test
    void auditPasswordPlaceholderIsReadFromItsFile() throws Exception {
        Path f = tmp.resolve("db-password");
        Files.writeString(f, "from-the-file\n");
        Files.setPosixFilePermissions(f, PosixFilePermissions.fromString("r--------"));
        com.xogtatech.artio.dr.audit.AuditConfig audit = DaemonConfig.parseAudit(
                auditWithPassword("${ARTIO_DR_DB_PASSWORD}"),
                Map.of("ARTIO_DR_DB_PASSWORD_FILE", f.toString()), true);
        assertThat(audit.password).isEqualTo("from-the-file");
    }

    @Test
    void auditPasswordPlaceholderIsNeverUsedLiterally() {
        // Unset: an error naming the file form, not the text "${...}" sent to
        // the database as a password.
        assertThatThrownBy(() -> DaemonConfig.parseAudit(
                auditWithPassword("${ARTIO_DR_DB_PASSWORD}"), Map.of(), true))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("ARTIO_DR_DB_PASSWORD_FILE");
        // In the environment: refused by default, accepted under the opt-in.
        Map<String, String> env = Map.of("ARTIO_DR_DB_PASSWORD", "env-value");
        assertThatThrownBy(() -> DaemonConfig.parseAudit(
                auditWithPassword("${ARTIO_DR_DB_PASSWORD}"), env, true))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("-allow-env-secrets");
        assertThat(DaemonConfig.parseAudit(auditWithPassword("${ARTIO_DR_DB_PASSWORD}"), env, false)
                .password).isEqualTo("env-value");
        assertThat(DaemonConfig.parseAudit(auditWithPassword("literal"), Map.of(), true).password)
                .isEqualTo("literal");
    }
}
