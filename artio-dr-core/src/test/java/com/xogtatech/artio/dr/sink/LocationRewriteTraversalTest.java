// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pentest 2026-12-21, E-4: a location the rewrite owns must not be steerable
 * outside the target prefix, and a location it does not own must not be
 * rewritten. The same vectors as the Go daemon's location_traversal_test.go.
 */
class LocationRewriteTraversalTest {

    static final List<String> UNSAFE_SUFFIXES = List.of(
            "/../../etc",
            "/t/../../../etc/passwd",
            "/..",
            "/./t",
            "/t//x",
            "/%2e%2e/%2e%2e/etc",
            "/%2E%2E/x",
            "/%2e%2e%2f%2e%2e%2fetc",
            "/t%2f..%2f..%2fetc",
            "/%252e%252e/%252e%252e/etc",
            "/%25%32%65%25%32%65/x",
            "/\\u002e\\u002e/\\u002e\\u002e/etc",
            "/t\\/..\\/..\\/etc",
            "/t\\\\..");

    private static String body(String location) {
        return "{\"tableObjJson\":\"{\\\"sd\\\":{\\\"location\\\":\\\"" + location
                + "\\\"}}\",\"location\":\"" + location + "\"}";
    }

    @Test
    void prefixModeRefusesTraversalAfterTheSourcePrefix() {
        LocationRewrite rw = LocationRewrite.prefix("hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror");
        for (String suffix : UNSAFE_SUFFIXES) {
            String location = "hdfs://primary:8020/warehouse" + suffix;
            assertThatThrownBy(() -> rw.rewriteBody(body(location)))
                    .as(location).isInstanceOf(IllegalArgumentException.class);
            if (!suffix.contains("\\")) {
                assertThatThrownBy(() -> rw.rewriteLocation(location))
                        .as(location).isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void relativeModeRefusesTraversalAfterTheAuthority() {
        LocationRewrite rw = LocationRewrite.relative(List.of("primary:8020", "nameservice1"));
        for (String authority : List.of("hdfs://primary:8020", "hdfs://nameservice1", "HDFS://PRIMARY:8020")) {
            for (String suffix : UNSAFE_SUFFIXES) {
                String location = authority + "/warehouse" + suffix;
                assertThatThrownBy(() -> rw.rewriteBody(body(location)))
                        .as(location).isInstanceOf(IllegalArgumentException.class);
                if (!suffix.contains("\\")) {
                    assertThatThrownBy(() -> rw.rewriteLocation(location))
                            .as(location).isInstanceOf(IllegalArgumentException.class);
                }
            }
        }
    }

    @Test
    void prefixMatchesOnlyAtASegmentBoundary() {
        LocationRewrite rw = LocationRewrite.prefix("hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror");
        for (String foreign : List.of(
                "hdfs://primary:8020/warehouse-evil/t",
                "hdfs://primary:8020/warehouse.bak/t",
                "hdfs://primary:8020/warehouse%2fx/t",
                "hdfs://primary:80201/warehouse/t",
                "xhdfs://primary:8020/warehouse/t",
                "s3a://bucket/hdfs://primary:8020/warehouse/t")) {
            assertThat(rw.rewriteBody(body(foreign))).as(foreign).isEqualTo(body(foreign));
            assertThat(rw.rewriteLocation(foreign)).as(foreign).isEqualTo(foreign);
        }
        assertThat(rw.rewriteLocation("hdfs://primary:8020/warehouse")).isEqualTo("hdfs://dr:8020/mirror");
        assertThat(rw.rewriteLocation("hdfs://primary:8020/warehouse/db.db/t"))
                .isEqualTo("hdfs://dr:8020/mirror/db.db/t");
        assertThat(rw.rewriteLocation("hdfs://primary:8020/warehouse/t/dt=1 2%3A3"))
                .isEqualTo("hdfs://dr:8020/mirror/t/dt=1 2%3A3");
        assertThat(rw.rewriteBody(body("hdfs://primary:8020/warehouse/db.db/t")))
                .isEqualTo(body("hdfs://dr:8020/mirror/db.db/t"));
    }

    @Test
    void relativeStripsOnlyListedAuthoritiesExactly() {
        assertThatThrownBy(() -> LocationRewrite.relative(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LocationRewrite.relative(null))
                .isInstanceOf(IllegalArgumentException.class);
        LocationRewrite rw = LocationRewrite.relative(List.of("primary:8020"));
        for (String foreign : List.of(
                "hdfs://primary/warehouse/t",
                "hdfs://primary:9999/warehouse/t",
                "hdfs://user@primary:8020/warehouse/t",
                "hdfs://primary:8020.evil/warehouse/t",
                "hdfs://evil:8020/warehouse/t",
                "s3a://primary:8020/warehouse/t")) {
            assertThat(rw.rewriteBody(body(foreign))).as(foreign).isEqualTo(body(foreign));
            assertThat(rw.rewriteLocation(foreign)).as(foreign).isEqualTo(foreign);
        }
        assertThat(rw.rewriteLocation("hdfs://primary:8020/warehouse/t")).isEqualTo("/warehouse/t");
        assertThat(rw.rewriteBody(body("hdfs://primary:8020/warehouse/t"))).isEqualTo(body("/warehouse/t"));
    }

    @Test
    void uncleanConfiguredPrefixesAreRefused() {
        assertThatThrownBy(() -> LocationRewrite.prefix("hdfs://p:8020/warehouse/..", "hdfs://dr:8020/m"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LocationRewrite.prefix("hdfs://p:8020/w", "hdfs://dr:8020/m/../.."))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LocationRewrite.prefix("hdfs://p:8020/w", "hdfs://dr:8020/m/%2e%2e"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LocationRewrite.prefix("warehouse", "hdfs://dr:8020/m"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void hmsSinkRefusesAnUnsafeEventWithoutReplayingOrStopping() throws Exception {
        List<String> replayed = new ArrayList<>();
        HmsMetadataSink sink = new HmsMetadataSink("t", "thrift://dr:9083",
                LocationRewrite.prefix("hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror"),
                new HmsMetadataSink.HmsReplayer() {
                    @Override public void apply(HmsEvent e, String b) { replayed.add(b); }
                    @Override public void close() {}
                });
        HmsEvent bad = new HmsEvent(1L, HmsEvent.Type.CREATE_TABLE, "db", "t", null,
                body("hdfs://primary:8020/warehouse/../../etc"), Instant.now());
        sink.replay(bad, List.<CopyCompletion>of());
        assertThat(replayed).isEmpty();
        assertThat(sink.getEventsReplayedTotal()).isZero();
    }

    @Test
    void glueSinkUsesTheSameBoundaryAndRefusal() throws Exception {
        List<String> replayed = new ArrayList<>();
        GlueMetadataSink sink = new GlueMetadataSink("g", "us-east-1", null,
                "s3://src/warehouse", "s3://dst/mirror",
                new GlueMetadataSink.GlueReplayer() {
                    @Override public void apply(HmsEvent e, String b) { replayed.add(b); }
                    @Override public void close() {}
                });
        sink.replay(new HmsEvent(1L, HmsEvent.Type.CREATE_TABLE, "db", "t", null,
                body("s3://src/warehouse-evil/t"), Instant.now()), List.of());
        sink.replay(new HmsEvent(2L, HmsEvent.Type.CREATE_TABLE, "db", "t", null,
                body("s3://src/warehouse/../../x"), Instant.now()), List.of());
        assertThat(replayed).containsExactly(body("s3://src/warehouse-evil/t"));
    }

    /**
     * An Iceberg table in the metastore names its metadata file in the table's
     * parameters; metadata_location and previous_metadata_location follow the
     * same rules as the storage location, raw or JSON-escaped. This engine has
     * no Iceberg metadata rewrite of its own: these parameters are the only
     * Iceberg locations it carries.
     */
    @Test
    void icebergMetadataLocationParametersFollowTheSameRules() {
        LocationRewrite rw = LocationRewrite.prefix("hdfs://primary:8020/warehouse", "hdfs://dr:8020/mirror");
        for (String param : List.of("metadata_location", "previous_metadata_location")) {
            for (String suffix : UNSAFE_SUFFIXES) {
                String location = "hdfs://primary:8020/warehouse/db.db/t/metadata" + suffix;
                assertThatThrownBy(() -> rw.rewriteBody(icebergBody(param, location)))
                        .as(param + " " + location).isInstanceOf(IllegalArgumentException.class);
            }
            String foreign = "hdfs://primary:8020/warehouse-evil/db.db/t/metadata/v1.metadata.json";
            assertThat(rw.rewriteBody(icebergBody(param, foreign)))
                    .contains("\\\"" + param + "\\\":\\\"" + foreign + "\\\"")
                    .doesNotContain("mirror-evil");
            assertThat(rw.rewriteBody(icebergBody(param,
                    "hdfs://primary:8020/warehouse/db.db/t/metadata/00001-a.metadata.json")))
                    .contains("hdfs://dr:8020/mirror/db.db/t/metadata/00001-a.metadata.json");
        }
    }

    private static String icebergBody(String param, String location) {
        return "{\"tableObjJson\":\"{\\\"sd\\\":{\\\"location\\\":\\\"hdfs://primary:8020/warehouse/db.db/t\\\"},"
                + "\\\"parameters\\\":{\\\"table_type\\\":\\\"ICEBERG\\\",\\\"" + param + "\\\":\\\""
                + location + "\\\"}}\"}";
    }
}
