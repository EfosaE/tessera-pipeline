CREATE TABLE upload_metadata (
    id         UUID PRIMARY KEY,
    filename   TEXT        NOT NULL,
    raw_key    TEXT        NOT NULL,
    job_id     UUID REFERENCES jobs (id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_upload_metadata_job_id ON upload_metadata (job_id)
    WHERE job_id IS NOT NULL;
