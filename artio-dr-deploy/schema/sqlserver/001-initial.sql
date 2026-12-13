-- ╔═══════════════════════════════════════════════════════════════════════════╗
-- ║  Artio DR — Audit Schema (Microsoft SQL Server 2019+)                     ║
-- ║  Version 1                                                                ║
-- ║                                                                           ║
-- ║  Copyright 2026 Xogta Technologies Limited.                               ║
-- ║  SPDX-License-Identifier: BUSL-1.1 (see LICENSE at the repository root).  ║
-- ╚═══════════════════════════════════════════════════════════════════════════╝

-- Pre-run (in the target database, typically the HMS database):
--   USE metastore;
--   CREATE LOGIN artio_dr_user WITH PASSWORD = '<strong-password>';
--   CREATE USER artio_dr_user FOR LOGIN artio_dr_user;

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'artio_dr')
BEGIN
    EXEC('CREATE SCHEMA artio_dr AUTHORIZATION dbo');
END
GO

-- ── Main audit table ───────────────────────────────────────────────────────

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID('artio_dr.batches'))
BEGIN
    CREATE TABLE artio_dr.batches (
        batch_id              VARCHAR(64)    NOT NULL,
        canonical_path        VARCHAR(512)   NOT NULL,
        first_tx_id           BIGINT         NOT NULL,
        last_tx_id            BIGINT         NOT NULL,
        task_count            INT            NOT NULL,
        dispatched_at         DATETIME2(3)   NOT NULL,
        completed_at          DATETIME2(3),
        duration_ms           BIGINT,
        status                VARCHAR(16)    NOT NULL,
        sinks                 VARCHAR(512)   NOT NULL,
        total_bytes           BIGINT         DEFAULT 0,
        failed_tx_ids         NVARCHAR(MAX),  -- JSON-valid string; app-enforced
        failure_sample        NVARCHAR(MAX),
        failure_spill_path    VARCHAR(1024),
        CONSTRAINT pk_batches PRIMARY KEY CLUSTERED (batch_id),
        CONSTRAINT chk_batches_status CHECK (status IN ('OK', 'PARTIAL', 'FAILED'))
    );

    CREATE INDEX idx_batches_dispatched ON artio_dr.batches (dispatched_at DESC);
    CREATE INDEX idx_batches_path_time  ON artio_dr.batches (canonical_path, dispatched_at DESC);

    -- SQL Server supports filtered indexes — use for efficiency
    CREATE INDEX idx_batches_failures ON artio_dr.batches (status, dispatched_at DESC)
        WHERE status <> 'OK';
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID('artio_dr.acid_excluded'))
BEGIN
    CREATE TABLE artio_dr.acid_excluded (
        database_name         VARCHAR(256)  NOT NULL,
        table_name            VARCHAR(256)  NOT NULL,
        detected_at           DATETIME2(3)  NOT NULL,
        reason                NVARCHAR(MAX),
        CONSTRAINT pk_acid_excluded PRIMARY KEY CLUSTERED (database_name, table_name)
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID('artio_dr.failover_events'))
BEGIN
    CREATE TABLE artio_dr.failover_events (
        event_id              BIGINT         IDENTITY(1,1) NOT NULL,
        from_host             VARCHAR(256),
        to_host               VARCHAR(256),
        reason                VARCHAR(32),
        occurred_at           DATETIME2(3)   NOT NULL,
        CONSTRAINT pk_failover_events PRIMARY KEY CLUSTERED (event_id)
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID('artio_dr.catchup_runs'))
BEGIN
    CREATE TABLE artio_dr.catchup_runs (
        run_id                VARCHAR(64)    NOT NULL,
        trigger_reason        VARCHAR(32),
        started_at            DATETIME2(3),
        completed_at          DATETIME2(3),
        distcp_app_id         VARCHAR(64),
        events_buffered       BIGINT,
        events_drained        BIGINT,
        status                VARCHAR(16),
        CONSTRAINT pk_catchup_runs PRIMARY KEY CLUSTERED (run_id)
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID('artio_dr.schema_version'))
BEGIN
    CREATE TABLE artio_dr.schema_version (
        version               INT            NOT NULL,
        applied_at            DATETIME2(3)   NOT NULL,
        CONSTRAINT pk_schema_version PRIMARY KEY CLUSTERED (version)
    );
    INSERT INTO artio_dr.schema_version (version, applied_at) VALUES (1, SYSUTCDATETIME());
END
GO
