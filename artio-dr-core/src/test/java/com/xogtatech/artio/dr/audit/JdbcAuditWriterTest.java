/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.audit;

import com.xogtatech.artio.dr.common.BatchOutcome;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test for the audit pipeline using H2 in PostgreSQL compatibility
 * mode. Exercises: driver loading, dialect detection, schema validation, async
 * buffer, batched INSERT, spill decision point.
 */
class JdbcAuditWriterTest {

    // H2 with Postgres mode gives us a close-enough dialect match for Artio DR's purposes.
    // The actual multi-RDBMS qualification logic is tested separately in DatabaseDialectTest.
    private static final String URL = "jdbc:h2:mem:artio_audit_test;MODE=PostgreSQL;DB_CLOSE_DELAY=-1;INIT=CREATE SCHEMA IF NOT EXISTS artio_dr";

    private ConnectionHolder connections;
    private JdbcAuditWriter  writer;

    @BeforeEach
    void setUp() throws Exception {
        JdbcDriverLoader loader = new JdbcDriverLoader(
                URL, "sa", "", "org.h2.Driver", Collections.emptyList(), new Properties());
        connections = new ConnectionHolder(loader, 2, 5000L);

        // Create schema using H2's PG-compat dialect.
        // IMPORTANT: H2 uppercases unquoted identifiers, but the POSTGRES
        // dialect emits quoted lowercase ("artio_dr"."batches"). The DDL must
        // therefore use quoted lowercase identifiers too, or the INSERTs
        // will fail with "Schema artio_dr not found".
        // Also: H2 requires the schema to exist BEFORE creating quoted tables.
        try (Connection c = connections.borrow();
             Statement s = c.createStatement()) {
            s.execute("CREATE SCHEMA IF NOT EXISTS \"artio_dr\"");
            s.execute("CREATE TABLE IF NOT EXISTS \"artio_dr\".\"batches\" (" +
                    "\"batch_id\" VARCHAR(64) PRIMARY KEY, " +
                    "\"canonical_path\" VARCHAR(512) NOT NULL, " +
                    "\"first_tx_id\" BIGINT NOT NULL, " +
                    "\"last_tx_id\" BIGINT NOT NULL, " +
                    "\"task_count\" INT NOT NULL, " +
                    "\"dispatched_at\" TIMESTAMP NOT NULL, " +
                    "\"completed_at\" TIMESTAMP, " +
                    "\"duration_ms\" BIGINT, " +
                    "\"status\" VARCHAR(16) NOT NULL, " +
                    "\"sinks\" VARCHAR(512) NOT NULL, " +
                    "\"total_bytes\" BIGINT DEFAULT 0, " +
                    "\"failed_tx_ids\" CLOB, " +
                    "\"failure_sample\" CLOB, " +
                    "\"failure_spill_path\" VARCHAR(1024))");
            connections.returnConnection(c);
        }
        // The named in-memory DB outlives individual tests (DB_CLOSE_DELAY=-1),
        // so rows written by one test would leak into the next once flushing
        // actually works.
        try (Connection c = connections.borrow();
             Statement s = c.createStatement()) {
            s.execute("DELETE FROM \"artio_dr\".\"batches\"");
            connections.returnConnection(c);
        }

        writer = new JdbcAuditWriter(
                connections,
                DatabaseDialect.POSTGRES,   // H2 PG-compat mode reports H2; use POSTGRES dialect for quoting
                "artio_dr",
                /* spillWriter */ null,
                /* inlineThreshold */ 50,
                /* queueCapacity */ 1000,
                /* flushMaxRows */ 100,
                /* flushIntervalMs */ 50);
        writer.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (writer != null) writer.stop();
        if (connections != null) connections.close();
    }

    @Test
    void writesHealthyBatchAsSingleRow() throws Exception {
        BatchOutcome outcome = new BatchOutcome(
                "b-test-001",
                "sales.orders/dt=2026-04-16",
                100L, 105L, 6,
                Instant.now().minusSeconds(5),
                Instant.now(),
                BatchOutcome.Status.OK,
                List.of("dr-primary"),
                1024L * 1024 * 128,
                Collections.emptyList(),
                null,
                null);

        writer.write(outcome);
        waitForFlush(500);

        try (Connection c = connections.borrow();
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT \"batch_id\", \"status\", \"task_count\", \"total_bytes\", " +
                                           "\"failed_tx_ids\", \"failure_spill_path\" FROM \"artio_dr\".\"batches\"")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("batch_id")).isEqualTo("b-test-001");
            assertThat(rs.getString("status")).isEqualTo("OK");
            assertThat(rs.getInt("task_count")).isEqualTo(6);
            assertThat(rs.getLong("total_bytes")).isEqualTo(1024L * 1024 * 128);
            assertThat(rs.getString("failed_tx_ids")).isNull();
            assertThat(rs.getString("failure_spill_path")).isNull();
            assertThat(rs.next()).isFalse();
            connections.returnConnection(c);
        }

        assertThat(writer.getRowsWrittenTotal()).isEqualTo(1L);
        assertThat(writer.isDbHealthy()).isTrue();
    }

    @Test
    void recordsFailedTxIdsAsInlineJson() throws Exception {
        BatchOutcome outcome = new BatchOutcome(
                "b-test-002",
                "sales.orders/dt=2026-04-16",
                200L, 210L, 11,
                Instant.now().minusSeconds(5),
                Instant.now(),
                BatchOutcome.Status.PARTIAL,
                List.of("dr-primary", "s3-cold"),
                2048L,
                Arrays.asList(203L, 207L, 209L),
                "S3CopySink: SocketTimeoutException",
                null);

        writer.write(outcome);
        waitForFlush(500);

        try (Connection c = connections.borrow();
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT \"status\", \"failed_tx_ids\", \"failure_sample\", \"sinks\" FROM \"artio_dr\".\"batches\" WHERE \"batch_id\" = 'b-test-002'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("status")).isEqualTo("PARTIAL");
            assertThat(rs.getString("failed_tx_ids")).contains("203", "207", "209");
            assertThat(rs.getString("failure_sample")).contains("SocketTimeoutException");
            assertThat(rs.getString("sinks")).isEqualTo("dr-primary,s3-cold");
            connections.returnConnection(c);
        }
    }

    @Test
    void writeIsNonBlockingUnderQueueOverflow() {
        // Configure a tiny queue by creating a new writer
        JdbcAuditWriter smallQueue = new JdbcAuditWriter(
                connections, DatabaseDialect.POSTGRES, "artio_dr",
                null, 50, /* queueCap */ 5, 100, 10000L);
        smallQueue.start();
        try {
            for (int i = 0; i < 1000; i++) {
                smallQueue.write(sampleOutcome("b-overflow-" + i));
            }
            // Must not throw, must not block — just drops most
            assertThat(smallQueue.getRowsDroppedTotal()).isGreaterThan(0L);
        } finally {
            try { smallQueue.stop(); } catch (Exception ignore) {}
        }
    }

    @Test
    void batchedFlushHandlesMultipleOutcomes() throws Exception {
        for (int i = 0; i < 25; i++) {
            writer.write(sampleOutcome("b-multi-" + i));
        }
        waitForFlush(1000);

        try (Connection c = connections.borrow();
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM \"artio_dr\".\"batches\" WHERE \"batch_id\" LIKE 'b-multi-%'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isEqualTo(25);
            connections.returnConnection(c);
        }
    }

    // ── helpers ───────────────────────────────────────────────────────────

    private BatchOutcome sampleOutcome(String id) {
        return new BatchOutcome(
                id,
                "sales.orders/dt=2026-04-16",
                1L, 1L, 1,
                Instant.now().minusSeconds(1),
                Instant.now(),
                BatchOutcome.Status.OK,
                List.of("dr-primary"),
                1024L,
                Collections.emptyList(),
                null, null);
    }

    private void waitForFlush(long maxWaitMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + maxWaitMs;
        while (writer.getQueueDepth() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        // Extra breathing room for the flush itself to commit
        Thread.sleep(150);
    }
}
