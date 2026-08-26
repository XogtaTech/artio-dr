/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.delay;

import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class CanonicalPathResolverTest {

    @Test
    void correlatedEventUsesHmsKey() {
        HdfsEvent h = closeEvent(100, "/warehouse/db.db/t/dt=A/f.parq");
        HmsEvent  m = new HmsEvent(101, HmsEvent.Type.ADD_PARTITION,
                "mydb", "mytable", "dt=X", "{}", Instant.now());
        CorrelatedEvent ce = CorrelatedEvent.correlated(h, m);

        assertThat(CanonicalPathResolver.resolve(ce)).isEqualTo("mydb.mytable/dt=X");
    }

    @Test
    void hdfsOnlyEventDerivesFromPath() {
        HdfsEvent h = closeEvent(200, "/warehouse/sales.db/orders/region=US/dt=2026-04-16/f.parq");
        CorrelatedEvent ce = CorrelatedEvent.hdfsOnly(h);

        assertThat(CanonicalPathResolver.resolve(ce))
                .isEqualTo("sales.orders/region=US/dt=2026-04-16");
    }

    @Test
    void hmsOnlyEventUsesCorrelationKey() {
        HmsEvent m = new HmsEvent(300, HmsEvent.Type.ALTER_TABLE,
                "analytics", "daily_metrics", null, "{}", Instant.now());
        CorrelatedEvent ce = CorrelatedEvent.hmsOnly(m);

        assertThat(CanonicalPathResolver.resolve(ce)).isEqualTo("analytics.daily_metrics");
    }

    @Test
    void nonWarehousePathFallsBackToUnscoped() {
        HdfsEvent h = closeEvent(400, "/tmp/staging/file.parquet");
        CorrelatedEvent ce = CorrelatedEvent.hdfsOnly(h);

        assertThat(CanonicalPathResolver.resolve(ce))
                .isEqualTo(CanonicalPathResolver.UNSCOPED);
    }

    @Test
    void databaseLevelHmsEventFallsBackToUnscoped() {
        HmsEvent m = new HmsEvent(500, HmsEvent.Type.CREATE_DATABASE,
                "newdb", null, null, "{}", Instant.now());
        CorrelatedEvent ce = CorrelatedEvent.hmsOnly(m);

        assertThat(CanonicalPathResolver.resolve(ce))
                .isEqualTo(CanonicalPathResolver.UNSCOPED);
    }

    private static HdfsEvent closeEvent(long txId, String path) {
        return new HdfsEvent(txId, HdfsEvent.Type.CLOSE, path, null,
                1024, List.of(), Instant.now());
    }
}
