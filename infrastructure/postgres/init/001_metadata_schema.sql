CREATE TABLE batch_runs (
    batch_id        varchar(100) primary key,
    pipeline_name   varchar(100) not null,
    source_name     varchar(100) not null,

    started_at      timestamptz not null,
    completed_at    timestamptz,

    status          varchar(20) not null,

    records_processed   bigint default 0,

    created_at      timestamptz not null default current_timestamp,

    constraint batch_runs_status_check 
        check (status in ('RUNNING', 'SUCCESS', 'FAILED'))
);

CREATE TABLE ingestion_manifests (
    manifest_id           BIGSERIAL PRIMARY KEY,

    batch_id              VARCHAR(100) NOT NULL,

    dataset_name          VARCHAR(100) NOT NULL,
    source_file           VARCHAR(255) NOT NULL,

    row_count             BIGINT NOT NULL,

    storage_path          TEXT NOT NULL,

    checksum              VARCHAR(128),

    created_at             TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_manifest_batch
        FOREIGN KEY (batch_id)
        REFERENCES batch_runs(batch_id),

    CONSTRAINT ingestion_manifest_row_count_check
        CHECK (row_count >= 0)
);

CREATE INDEX idx_ingestion_manifests_batch_id 
    on ingestion_manifests(batch_id);

CREATE INDEX idx_batch_runs_status
    ON batch_runs(status);

CREATE INDEX idx_batch_runs_started_at
    ON batch_runs(started_at);
