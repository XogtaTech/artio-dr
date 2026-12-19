// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.hms;

import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.stream.HmsEventStream;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Hive 4's default notification bodies (Base64 gzip) become the JSON Hive
 * 4's plain encoder writes for the same message; Hive 3.1 and plain Hive 4
 * bodies pass through untouched.
 */
class NotificationBodiesTest {

    @ParameterizedTest
    @ValueSource(strings = {"create-database", "drop-database", "create-table", "alter-table", "drop-table",
            "add-partition", "alter-partition", "drop-partition"})
    void inflatesHive4GzipBodies(String message) {
        String gzip = fixture("hive-4.1.0-gzip/" + message + ".b64");
        String json = fixture("hive-4.1.0-json/" + message + ".json");
        assertThat(gzip).startsWith("H4sI");
        assertThat(NotificationBodies.json(fixture("hive-4.1.0-gzip/FORMAT"), gzip)).isEqualTo(json);
        // A body whose format was not recorded is recognised by its gzip header.
        assertThat(NotificationBodies.json(null, gzip)).isEqualTo(json);
    }

    @Test
    void passesJsonBodiesThrough() {
        String hive31 = fixture("hive-3.1.3/create-table.json");
        assertThat(NotificationBodies.json("json-0.2", hive31)).isSameAs(hive31);
        assertThat(NotificationBodies.json(null, hive31)).isSameAs(hive31);
        assertThat(NotificationBodies.json("gzip(json-2.0)", null)).isNull();
    }

    @Test
    void refusesAGzipFormatBodyThatIsNotGzip() {
        assertThatThrownBy(() -> NotificationBodies.json("gzip(json-2.0)", "{\"db\":\"sales\"}"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NotificationBodies.json("gzip(json-2.0)", "bm90IGd6aXA="))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theEventStreamHandsOnJson() {
        NotificationEvent ne = new NotificationEvent(7L, 1_797_688_494, "CREATE_TABLE",
                fixture("hive-4.1.0-gzip/create-table.b64"));
        ne.setMessageFormat("gzip(json-2.0)");
        ne.setDbName("sales");
        ne.setTableName("orders");
        HmsEvent e = HmsEventStream.translate(ne);
        assertThat(e.getType()).isEqualTo(HmsEvent.Type.CREATE_TABLE);
        assertThat(e.getEventId()).isEqualTo(7L);
        assertThat(e.getMessageBody()).isEqualTo(fixture("hive-4.1.0-json/create-table.json"));
    }

    private static String fixture(String path) {
        try (InputStream in = NotificationBodiesTest.class.getResourceAsStream("/hive-notifications/" + path)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
