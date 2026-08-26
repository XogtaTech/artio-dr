/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.common;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PathFilterTest {

    @Test
    void allowAllByDefault() {
        PathFilter f = PathFilter.of(null, null);
        assertThat(f.isAllowAll()).isTrue();
        assertThat(f.shouldReplicate("/anything")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/dt=2026-04-17/a.parq")).isTrue();
    }

    @Test
    void nullPathAlwaysRejected() {
        PathFilter f = PathFilter.of(List.of("/warehouse/**"), null);
        assertThat(f.shouldReplicate(null)).isFalse();
    }

    @Test
    void singleStarDoesNotCrossSlash() {
        PathFilter f = PathFilter.of(List.of("/warehouse/*"), null);
        assertThat(f.shouldReplicate("/warehouse/orders")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/orders/data.parq")).isFalse();  // * doesn't cross /
    }

    @Test
    void doubleStarCrossesSlash() {
        PathFilter f = PathFilter.of(List.of("/warehouse/**"), null);
        assertThat(f.shouldReplicate("/warehouse/orders")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/orders/dt=2026/a.parq")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/dt=2026/a.parq")).isTrue();
    }

    @Test
    void excludeOverridesInclude() {
        PathFilter f = PathFilter.of(
                List.of("/warehouse/**"),
                List.of("/warehouse/**/_temporary/**"));
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/a.parq")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/_temporary/0/a.parq")).isFalse();
    }

    @Test
    void questionMarkMatchesSingleNonSlashChar() {
        PathFilter f = PathFilter.of(List.of("/warehouse/orders_?"), null);
        assertThat(f.shouldReplicate("/warehouse/orders_a")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/orders_1")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/orders_")).isFalse();       // ? requires exactly one char
        assertThat(f.shouldReplicate("/warehouse/orders_ab")).isFalse();     // ? is exactly one
        assertThat(f.shouldReplicate("/warehouse/orders_/x")).isFalse();     // ? doesn't match /
    }

    @Test
    void metacharactersAreEscaped() {
        // Dots in the path are literal, not regex any-char
        PathFilter f = PathFilter.of(List.of("/warehouse/sales.db/**"), null);
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders")).isTrue();
        assertThat(f.shouldReplicate("/warehouse/salesXdb/orders")).isFalse();   // dot is literal
    }

    @Test
    void noIncludeMeansAllowAllButExcludesStillApply() {
        PathFilter f = PathFilter.of(null, List.of("/tmp/**", "/user/*/trash/**"));
        assertThat(f.shouldReplicate("/warehouse/orders")).isTrue();
        assertThat(f.shouldReplicate("/tmp/anything")).isFalse();
        assertThat(f.shouldReplicate("/user/alice/trash/deleted.txt")).isFalse();
        assertThat(f.shouldReplicate("/user/alice/work.txt")).isTrue();
    }

    @Test
    void multipleIncludesAreUnioned() {
        PathFilter f = PathFilter.of(
                List.of("/warehouse/**", "/user/hive/warehouse/**"),
                null);
        assertThat(f.shouldReplicate("/warehouse/x")).isTrue();
        assertThat(f.shouldReplicate("/user/hive/warehouse/y")).isTrue();
        assertThat(f.shouldReplicate("/user/other/path")).isFalse();
    }

    @Test
    void realisticHivePatterns() {
        // A typical production config: include hive warehouses, exclude staging and temporary
        PathFilter f = PathFilter.of(
                List.of("/warehouse/**", "/user/hive/warehouse/**"),
                List.of(
                        "/warehouse/**/_temporary/**",
                        "/warehouse/**/.hive-staging_*/**",
                        "/warehouse/**/staging_*",
                        "/user/hive/warehouse/**/_temporary/**"));

        // Normal data — included
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/dt=2026-04-17/a.parq")).isTrue();

        // Hive staging artifacts — excluded
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/_temporary/0/a.parq")).isFalse();
        assertThat(f.shouldReplicate("/warehouse/sales.db/orders/.hive-staging_hive_123/-ext-10000/a.parq")).isFalse();
        assertThat(f.shouldReplicate("/warehouse/sales.db/staging_orders_new")).isFalse();

        // Outside the warehouse — excluded (no include match)
        assertThat(f.shouldReplicate("/tmp/scratch.parq")).isFalse();
        assertThat(f.shouldReplicate("/user/alice/notebooks/run.parq")).isFalse();
    }
}
