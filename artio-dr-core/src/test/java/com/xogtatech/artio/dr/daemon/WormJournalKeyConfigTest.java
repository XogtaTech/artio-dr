// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A WORM copy sink signs its journal with an HMAC key of its own, resolved
 * from the vault. Without one the daemon does not start; a key that equals
 * one of the sink's storage credentials is refused, because whoever holds
 * those could then re-sign the journal.
 */
class WormJournalKeyConfigTest {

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

    private static String withSink(String extra) {
        return MINIMAL + """
                sinks:
                  - name: cold
                    copy:
                      kind: S3
                      bucket: artio-backup
                      sourcePrefix: hdfs://primary-nn:8020
                      hadoop.artio.dr.sink.writeMode: WORM
                      hadoop.artio.dr.sink.wormJournalDir: s3a://artio-backup/_journal
                      hadoop.fs.s3a.secret.key: storage-secret-value-0123456789abcdef
            """ + extra;
    }

    private static DaemonConfig load(String yaml) {
        return DaemonConfig.loadFromYaml(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
    }

    private static String keyLine(String key) {
        return "          hadoop.artio.dr.sink.wormJournalHmacKey: " + key + "\n";
    }

    @Test
    void aWormSinkWithoutAJournalKeyIsRefused() {
        assertThatThrownBy(() -> load(withSink("")))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("wormJournalHmacKey");
    }

    @Test
    void aShortJournalKeyIsRefused() {
        assertThatThrownBy(() -> load(withSink(keyLine("short"))))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("wormJournalHmacKey");
    }

    @Test
    void aJournalKeyEqualToAStorageCredentialIsRefused() {
        assertThatThrownBy(() -> load(withSink(keyLine("storage-secret-value-0123456789abcdef"))))
                .isInstanceOf(ConfigValidationException.class)
                .hasMessageContaining("separate secret")
                .hasMessageNotContaining("storage-secret-value");
    }

    @Test
    void aWormSinkWithItsOwnKeyLoads() {
        assertThat(load(withSink(keyLine("vault-rendered-journal-key-0123456789abcdef"))).hasWormCopySinks())
                .isTrue();
    }
}
