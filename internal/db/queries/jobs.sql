-- name: CreateJob :one
INSERT INTO jobs (id, dataset_id, status, config, input_count)
VALUES ($1, $2, $3, $4, $5)
RETURNING *;

-- name: GetJob :one
SELECT * FROM jobs WHERE id = $1;

-- name: UpdateJobStatus :exec
UPDATE jobs SET status = $2, updated_at = now() WHERE id = $1;

-- name: AddJobCounts :exec
-- Additive update so concurrent workers never overwrite each other.
-- Must run in the same transaction as CompleteBatch.
UPDATE jobs
SET accepted_count  = accepted_count  + $2,
    duplicate_count = duplicate_count + $3,
    invalid_count   = invalid_count   + $4,
    filtered_count  = filtered_count  + $5,
    updated_at      = now()
WHERE id = $1;

-- name: FinaliseJobIfDone :execrows
-- Conditional UPDATE: safe to call repeatedly and from many workers.
-- name: FinaliseJobIfDone :execrows
UPDATE jobs AS j
SET status = 'COMPLETED',
    updated_at = now()
WHERE j.id = $1
  AND j.status = 'RUNNING'
  AND NOT EXISTS (
      SELECT 1
      FROM batches AS b
      WHERE b.job_id = j.id
        AND b.status <> 'COMPLETED'
  );
