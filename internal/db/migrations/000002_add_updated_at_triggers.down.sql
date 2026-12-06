DROP TRIGGER IF EXISTS trg_batches_updated_at ON batches;

DROP TRIGGER IF EXISTS trg_jobs_updated_at ON jobs;

DROP FUNCTION IF EXISTS set_updated_at();