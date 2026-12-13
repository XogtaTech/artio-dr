// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class WatermarksTest {

    private final ObjectMapper json = JsonMapper.instance();

    @Test
    void uninitializedRecognizedAsSuch() {
        Watermarks w = Watermarks.uninitialized();
        assertThat(w.isInitialized()).isFalse();
        assertThat(w.getLastHdfsTxId()).isEqualTo(Watermarks.UNINITIALIZED);
    }

    @Test
    void withHdfsTxIdReturnsNewInstanceAndUpdatesTimestamp() throws Exception {
        Watermarks base = new Watermarks(1L, 2L, Instant.parse("2026-01-01T00:00:00Z"));
        Thread.sleep(5);
        Watermarks updated = base.withHdfsTxId(42L);

        assertThat(updated.getLastHdfsTxId()).isEqualTo(42L);
        assertThat(updated.getLastHmsEventId()).isEqualTo(2L);
        assertThat(updated.getUpdatedAt()).isAfter(base.getUpdatedAt());
        // Original unchanged
        assertThat(base.getLastHdfsTxId()).isEqualTo(1L);
    }

    @Test
    void serializesAndDeserializesThroughJackson() throws Exception {
        Watermarks original = new Watermarks(
                100L, 200L, Instant.parse("2026-04-15T12:00:00Z"));
        String serialized = json.writeValueAsString(original);

        // Instants must be ISO-8601 strings, not epoch numbers
        assertThat(serialized).contains("2026-04-15T12:00:00Z");

        Watermarks roundTrip = json.readValue(serialized, Watermarks.class);
        assertThat(roundTrip).isEqualTo(original);
    }

    @Test
    void nullUpdatedAtDefaultsToEpoch() {
        Watermarks w = new Watermarks(1L, 1L, null);
        assertThat(w.getUpdatedAt()).isEqualTo(Instant.EPOCH);
    }
}
