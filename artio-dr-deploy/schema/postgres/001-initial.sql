-- ╔═══════════════════════════════════════════════════════════════════════════╗
-- ║  Artio DR — Audit Schema (PostgreSQL)                                     ║
-- ║  Version 1                                                                ║
-- ║                                                                           ║
-- ║  Copyright 2026 Xogta Technologies Limited.                               ║
-- ║  SPDX-License-Identifier: BUSL-1.1 (see LICENSE at the repository root).  ║
-- ╚═══════════════════════════════════════════════════════════════════════════╝
--
-- Deployment notes:
--   1. Create schema on the same instance that hosts HMS (SHARED_WITH_HMS mode)
--      or on an operator-provided separate instance (SEPARATE mode)
--   2. Create a dedicated user with permissions scoped to this schema only
--   3. The daemon validates schema presence on boot and fails loud if absent
--
-- Sizing (one row per dispatched batch):
--   Small cluster  (~100 nodes):   ~1-3 GB/day
--   Medium cluster (~500 nodes):   ~5-15 GB/day
--   Large cluster  (~2000 nodes):  ~10-30 GB/day

CREATE SCHEMA IF NOT EXISTS artio_dr;

-- ── Main audit table: one row per dispatched batch ─────────────────────────
--
-- Healthy operation: compact ~150-byte row, failed_tx_ids NULL
-- Transient failures: small JSONB array, failure_sample populated
-- Systemic failures: failure_spill_path points to per-task HDFS JSONL file

CREATE TABLE IF NOT EXISTS artio_dr.batches (
    batch_id              VARCHAR(64)   PRIMARY KEY,
    canonical_path        VARCHAR(512)  NOT NULL,
    first_tx_id           BIGINT        NOT NULL,
    last_tx_id            BIGINT        NOT NULL,
    task_count            INTEGER       NOT NULL,
    dispatched_at         TIMESTAMP     NOT NULL,
    completed_at          TIMESTAMP,
    duration_ms           BIGINT,
    status                VARCHAR(16)   NOT NULL,
    sinks                 VARCHAR(512)  NOT NULL,
    total_bytes           BIGINT        DEFAULT 0,
    failed_tx_ids         JSONB,
    failure_sample        TEXT,
    failure_spill_path    VARCHAR(1024),
    CONSTRAINT chk_batches_status CHECK (status IN ('OK', 'PARTIAL', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_batches_dispatched
    ON artio_dr.batches (dispatched_at DESC);

CREATE INDEX IF NOT EXISTS idx_batches_path_time
    ON artio_dr.batches (canonical_path, dispatched_at DESC);

-- Partial index — only failures are indexed, stays small regardless of scale
CREATE INDEX IF NOT EXISTS idx_batches_failures
    ON artio_dr.batches (status, dispatched_at DESC)
    WHERE status <> 'OK';

-- ── Tables for operator queryability ───────────────────────────────────────

CREATE TABLE IF NOT EXISTS artio_dr.acid_excluded (
    database_name         VARCHAR(256)  NOT NULL,
    table_name            VARCHAR(256)  NOT NULL,
    detected_at           TIMESTAMP     NOT NULL,
    reason                TEXT,
    PRIMARY KEY (database_name, table_name)
);

CREATE TABLE IF NOT EXISTS artio_dr.failover_events (
    event_id              BIGSERIAL     PRIMARY KEY,
    from_host             VARCHAR(256),
    to_host               VARCHAR(256),
    reason                VARCHAR(32),
    occurred_at           TIMESTAMP     NOT NULL
);

CREATE TABLE IF NOT EXISTS artio_dr.catchup_runs (
    run_id                VARCHAR(64)   PRIMARY KEY,
    trigger_reason        VARCHAR(32),
    started_at            TIMESTAMP,
    completed_at          TIMESTAMP,
    distcp_app_id         VARCHAR(64),
    events_buffered       BIGINT,
    events_drained        BIGINT,
    status                VARCHAR(16)
);

-- ── Schema version tracking ────────────────────────────────────────────────
-- The daemon reads this table on boot. Missing entry OR version mismatch
-- causes the daemon to fail startup with a clear error.

CREATE TABLE IF NOT EXISTS artio_dr.schema_version (
    version               INTEGER       PRIMARY KEY,
    applied_at            TIMESTAMP     NOT NULL
);

INSERT INTO artio_dr.schema_version (version, applied_at)
    VALUES (1, CURRENT_TIMESTAMP)
    ON CONFLICT (version) DO NOTHING;

-- ── Recommended operator actions (not executed automatically) ──────────────
-- CREATE USER artio_dr_user WITH PASSWORD '<strong-password>';
-- GRANT USAGE ON SCHEMA artio_dr TO artio_dr_user;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA artio_dr TO artio_dr_user;
-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA artio_dr TO artio_dr_user;
-- ALTER DEFAULT PRIVILEGES IN SCHEMA artio_dr
--     GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO artio_dr_user;
