-- name: CreateDataset :one
INSERT INTO datasets (id, name, original_filename, original_key, total_documents)
VALUES ($1, $2, $3, $4, $5)
RETURNING *;

-- name: GetDataset :one
SELECT * FROM datasets WHERE id = $1;

-- name: CreateUploadMetadata :one
INSERT INTO upload_metadata (id, filename, raw_key)
VALUES ($1, $2, $3)
RETURNING id, filename, raw_key, job_id, created_at, updated_at;

-- name: GetUploadMetadata :one
SELECT id, filename, raw_key, job_id, created_at, updated_at
FROM upload_metadata
WHERE id = $1;

-- name: SetUploadJob :execrows
UPDATE upload_metadata
SET job_id = $2, updated_at = now()
WHERE id = $1 AND job_id IS NULL;
