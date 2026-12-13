-- ╔═══════════════════════════════════════════════════════════════════════════╗
-- ║  Artio DR — Audit Schema (Oracle 19c+)                                    ║
-- ║  Version 1                                                                ║
-- ║                                                                           ║
-- ║  Copyright 2026 Xogta Technologies Limited.                               ║
-- ║  SPDX-License-Identifier: BUSL-1.1 (see LICENSE at the repository root).  ║
-- ╚═══════════════════════════════════════════════════════════════════════════╝
--
-- In Oracle, "schema" == "user". Operator creates the ARTIO_DR user, connects
-- as ARTIO_DR, and runs this script. Tables land in the ARTIO_DR schema.
--
-- Pre-run:
--   CREATE USER artio_dr IDENTIFIED BY "<strong-password>";
--   GRANT CONNECT, RESOURCE TO artio_dr;
--   ALTER USER artio_dr QUOTA UNLIMITED ON USERS;
-- Then connect as artio_dr and run this script.

-- ── Main audit table ───────────────────────────────────────────────────────

CREATE TABLE batches (
    batch_id              VARCHAR2(64)   NOT NULL,
    canonical_path        VARCHAR2(512)  NOT NULL,
    first_tx_id           NUMBER(19)     NOT NULL,
    last_tx_id            NUMBER(19)     NOT NULL,
    task_count            NUMBER(10)     NOT NULL,
    dispatched_at         TIMESTAMP(3)   NOT NULL,
    completed_at          TIMESTAMP(3),
    duration_ms           NUMBER(19),
    status                VARCHAR2(16)   NOT NULL,
    sinks                 VARCHAR2(512)  NOT NULL,
    total_bytes           NUMBER(19)     DEFAULT 0,
    failed_tx_ids         CLOB           CHECK (failed_tx_ids IS JSON),
    failure_sample        CLOB,
    failure_spill_path    VARCHAR2(1024),
    CONSTRAINT pk_batches PRIMARY KEY (batch_id),
    CONSTRAINT chk_batches_status CHECK (status IN ('OK', 'PARTIAL', 'FAILED'))
);

CREATE INDEX idx_batches_dispatched ON batches (dispatched_at DESC);
CREATE INDEX idx_batches_path_time  ON batches (canonical_path, dispatched_at DESC);
CREATE INDEX idx_batches_status     ON batches (status, dispatched_at DESC);

CREATE TABLE acid_excluded (
    database_name         VARCHAR2(256)  NOT NULL,
    table_name            VARCHAR2(256)  NOT NULL,
    detected_at           TIMESTAMP(3)   NOT NULL,
    reason                CLOB,
    CONSTRAINT pk_acid_excluded PRIMARY KEY (database_name, table_name)
);

CREATE SEQUENCE seq_failover_events START WITH 1 INCREMENT BY 1 NOCACHE;

CREATE TABLE failover_events (
    event_id              NUMBER(19)     DEFAULT seq_failover_events.NEXTVAL NOT NULL,
    from_host             VARCHAR2(256),
    to_host               VARCHAR2(256),
    reason                VARCHAR2(32),
    occurred_at           TIMESTAMP(3)   NOT NULL,
    CONSTRAINT pk_failover_events PRIMARY KEY (event_id)
);

CREATE TABLE catchup_runs (
    run_id                VARCHAR2(64)   NOT NULL,
    trigger_reason        VARCHAR2(32),
    started_at            TIMESTAMP(3),
    completed_at          TIMESTAMP(3),
    distcp_app_id         VARCHAR2(64),
    events_buffered       NUMBER(19),
    events_drained        NUMBER(19),
    status                VARCHAR2(16),
    CONSTRAINT pk_catchup_runs PRIMARY KEY (run_id)
);

CREATE TABLE schema_version (
    version               NUMBER(10)     NOT NULL,
    applied_at            TIMESTAMP(3)   NOT NULL,
    CONSTRAINT pk_schema_version PRIMARY KEY (version)
);

-- Oracle has no ON CONFLICT; use MERGE to be idempotent
MERGE INTO schema_version sv
USING (SELECT 1 AS version FROM dual) src
ON (sv.version = src.version)
WHEN NOT MATCHED THEN
    INSERT (version, applied_at) VALUES (1, CURRENT_TIMESTAMP);

COMMIT;
