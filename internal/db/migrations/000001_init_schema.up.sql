CREATE TABLE datasets (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name              TEXT        NOT NULL,
    original_filename TEXT        NOT NULL,
    original_key      TEXT        NOT NULL,
    total_documents   BIGINT      NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dataset_id      UUID        NOT NULL REFERENCES datasets (id),
    status          TEXT        NOT NULL
                    CHECK (status IN ('ACCEPTED','QUEUED','RUNNING','COMPLETED','FAILED')),
    config          JSONB       NOT NULL,
    version         INT         NOT NULL DEFAULT 1,
    input_count     BIGINT      NOT NULL DEFAULT 0,
    accepted_count  BIGINT      NOT NULL DEFAULT 0,
    duplicate_count BIGINT      NOT NULL DEFAULT 0,
    invalid_count   BIGINT      NOT NULL DEFAULT 0,
    filtered_count  BIGINT      NOT NULL DEFAULT 0,
    error           TEXT        NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE batches (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id           UUID        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    batch_index      INT         NOT NULL,
    start_line       BIGINT      NOT NULL,
    end_line         BIGINT      NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'PENDING'
                     CHECK (status IN ('PENDING','LEASED','COMPLETED','FAILED')),
    attempts         INT         NOT NULL DEFAULT 0,
    worker_id        TEXT        NOT NULL DEFAULT '',
    lease_expires_at TIMESTAMPTZ,
    output_key       TEXT        NOT NULL DEFAULT '',
    input_count      BIGINT      NOT NULL DEFAULT 0,
    accepted_count   BIGINT      NOT NULL DEFAULT 0,
    duplicate_count  BIGINT      NOT NULL DEFAULT 0,
    invalid_count    BIGINT      NOT NULL DEFAULT 0,
    filtered_count   BIGINT      NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (job_id, batch_index)
);

CREATE INDEX idx_batches_claim ON batches (status, lease_expires_at);

-- Shared duplicate index. The primary key IS the duplicate detector:
-- the first INSERT for a (job, hash) wins, later ones conflict.
CREATE TABLE dedup_hashes (
    job_id         UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    content_hash   TEXT NOT NULL,
    first_batch_id UUID NOT NULL,
    first_doc_id   TEXT NOT NULL,
    PRIMARY KEY (job_id, content_hash)
);
