-- name: CreateBatch :exec
INSERT INTO batches (job_id, batch_index, start_line, end_line)
VALUES ($1, $2, $3, $4);

-- name: ListBatchesByJob :many
SELECT * FROM batches WHERE job_id = $1 ORDER BY batch_index;

-- name: ClaimNextBatch :one
-- Atomically lease one batch. FOR UPDATE SKIP LOCKED lets many workers call
-- this at once without blocking or claiming the same row. A LEASED batch
-- whose lease has expired is claimable again: that is crash recovery (M4).
UPDATE batches
SET status           = 'LEASED',
    worker_id        = sqlc.arg(worker_id),
    lease_expires_at = now() + make_interval(secs => sqlc.arg(lease_seconds)::float8),
    attempts         = attempts + 1,
    updated_at       = now()
WHERE id = (
    SELECT b.id FROM batches b
    WHERE b.status = 'PENDING'
       OR (b.status = 'LEASED' AND b.lease_expires_at < now())
    ORDER BY b.job_id, b.batch_index
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *;

-- name: CompleteBatch :execrows
-- Idempotent: the status guard means a second call changes 0 rows.
-- Caller: rows == 0 -> already completed -> do NOT add counts to the job again.
UPDATE batches
SET status           = 'COMPLETED',
    output_key       = $2,
    input_count      = $3,
    accepted_count   = $4,
    duplicate_count  = $5,
    invalid_count    = $6,
    filtered_count   = $7,
    lease_expires_at = NULL,
    updated_at       = now()
WHERE id = $1 AND status <> 'COMPLETED';
