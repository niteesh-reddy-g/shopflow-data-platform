-- Run history for every stage, and the reason a stage failed.
-- Safe to re-run: apply to an existing database with psql -f.

ALTER TABLE batch_runs
    ADD COLUMN IF NOT EXISTS error_message TEXT;

-- One row per Silver transformation and per ClickHouse load.
-- Ingestion lives in batch_runs and Gold in gold_batch_runs.
CREATE TABLE IF NOT EXISTS pipeline_stage_runs (
    stage_run_id       BIGSERIAL PRIMARY KEY,
    stage              VARCHAR(30) NOT NULL,
    batch_id           VARCHAR(100) NOT NULL REFERENCES batch_runs(batch_id),
    gold_run_id        BIGINT REFERENCES gold_batch_runs(run_id),
    status             VARCHAR(20) NOT NULL DEFAULT 'RUNNING',
    started_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at       TIMESTAMPTZ,
    records_processed  BIGINT,
    error_message      TEXT,
    CONSTRAINT pipeline_stage_runs_stage_check
        CHECK (stage IN ('SILVER', 'WAREHOUSE_LOAD')),
    CONSTRAINT pipeline_stage_runs_status_check
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_pipeline_stage_runs_batch_id
    ON pipeline_stage_runs(batch_id);

-- All four stages in one timeline.
CREATE OR REPLACE VIEW pipeline_run_history AS
SELECT 'INGESTION' AS stage,
       batch_id,
       NULL::bigint AS gold_run_id,
       status,
       started_at,
       completed_at,
       records_processed,
       error_message
FROM batch_runs
UNION ALL
SELECT 'GOLD', batch_id, run_id, status, started_at, completed_at,
       records_processed, error_message
FROM gold_batch_runs
UNION ALL
SELECT stage, batch_id, gold_run_id, status, started_at, completed_at,
       records_processed, error_message
FROM pipeline_stage_runs;
