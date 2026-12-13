-- ╔═══════════════════════════════════════════════════════════════════════════╗
-- ║  Artio DR — Audit Schema (MySQL 8.0+)                                     ║
-- ║  Version 1                                                                ║
-- ║                                                                           ║
-- ║  Copyright 2026 Xogta Technologies Limited.                               ║
-- ║  SPDX-License-Identifier: BUSL-1.1 (see LICENSE at the repository root).  ║
-- ╚═══════════════════════════════════════════════════════════════════════════╝
--
-- Note: MySQL conflates schema and database. Create a dedicated database rather
-- than a schema within the HMS database. The HMS instance itself can host both
-- the HMS database and this artio_dr database side by side.

CREATE DATABASE IF NOT EXISTS artio_dr
    CHARACTER SET utf8mb4
    COLLATE       utf8mb4_bin;

USE artio_dr;

-- ── Main audit table: one row per dispatched batch ─────────────────────────

CREATE TABLE IF NOT EXISTS batches (
    batch_id              VARCHAR(64)   NOT NULL,
    canonical_path        VARCHAR(512)  NOT NULL,
    first_tx_id           BIGINT        NOT NULL,
    last_tx_id            BIGINT        NOT NULL,
    task_count            INT           NOT NULL,
    dispatched_at         DATETIME(3)   NOT NULL,
    completed_at          DATETIME(3),
    duration_ms           BIGINT,
    status                VARCHAR(16)   NOT NULL,
    sinks                 VARCHAR(512)  NOT NULL,
    total_bytes           BIGINT        DEFAULT 0,
    failed_tx_ids         JSON,
    failure_sample        TEXT,
    failure_spill_path    VARCHAR(1024),
    PRIMARY KEY (batch_id),
    CONSTRAINT chk_batches_status CHECK (status IN ('OK', 'PARTIAL', 'FAILED'))
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;

CREATE INDEX idx_batches_dispatched ON batches (dispatched_at DESC);
CREATE INDEX idx_batches_path_time  ON batches (canonical_path, dispatched_at DESC);

-- MySQL doesn't support partial/filtered indexes pre-8.0.13.
-- Plain index on (status, dispatched_at) works — status is low-cardinality
-- but filter-friendly, and the index is still small in practice.
CREATE INDEX idx_batches_status     ON batches (status, dispatched_at DESC);

CREATE TABLE IF NOT EXISTS acid_excluded (
    database_name         VARCHAR(256)  NOT NULL,
    table_name            VARCHAR(256)  NOT NULL,
    detected_at           DATETIME(3)   NOT NULL,
    reason                TEXT,
    PRIMARY KEY (database_name, table_name)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS failover_events (
    event_id              BIGINT        NOT NULL AUTO_INCREMENT,
    from_host             VARCHAR(256),
    to_host               VARCHAR(256),
    reason                VARCHAR(32),
    occurred_at           DATETIME(3)   NOT NULL,
    PRIMARY KEY (event_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS catchup_runs (
    run_id                VARCHAR(64)   NOT NULL,
    trigger_reason        VARCHAR(32),
    started_at            DATETIME(3),
    completed_at          DATETIME(3),
    distcp_app_id         VARCHAR(64),
    events_buffered       BIGINT,
    events_drained        BIGINT,
    status                VARCHAR(16),
    PRIMARY KEY (run_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS schema_version (
    version               INT           NOT NULL,
    applied_at            DATETIME(3)   NOT NULL,
    PRIMARY KEY (version)
) ENGINE=InnoDB;

INSERT IGNORE INTO schema_version (version, applied_at)
    VALUES (1, CURRENT_TIMESTAMP(3));

-- ── Recommended operator actions ───────────────────────────────────────────
-- CREATE USER 'artio_dr_user'@'%' IDENTIFIED BY '<strong-password>';
-- GRANT SELECT, INSERT, UPDATE, DELETE ON artio_dr.* TO 'artio_dr_user'@'%';
-- FLUSH PRIVILEGES;
