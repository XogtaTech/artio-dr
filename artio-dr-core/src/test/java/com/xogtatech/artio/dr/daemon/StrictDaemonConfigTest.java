// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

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

    /** The configs shipped with the repository still load strictly. */
    @Test
    void shippedConfigsDecodeStrictly() throws Exception {
        Path root = Paths.get("..").toAbsolutePath().normalize();
        for (String config : new String[] {"docker/test/artio-dr.yaml", "docker/test/artio-dr-handoff.yaml"}) {
            Path path = root.resolve(config);
            assertThat(path).exists();
            String yaml = Files.readString(path);
            load(yaml);
        }
    }

}
