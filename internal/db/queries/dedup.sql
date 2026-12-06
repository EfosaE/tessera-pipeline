-- name: ClaimHash :one
-- is_first = true when this document first claims the hash
-- or when the existing claim belongs to the same batch and document.
-- already belongs to the same (batch, doc). The second case makes batch
-- retries safe: a re-run must not treat its own earlier work as duplicates.
INSERT INTO dedup_hashes AS dh (
    job_id,
    content_hash,
    first_batch_id,
    first_doc_id
)
VALUES ($1, $2, $3, $4)
ON CONFLICT (job_id, content_hash)
DO UPDATE SET
    content_hash = dh.content_hash
RETURNING (
    dh.first_batch_id = $3
    AND dh.first_doc_id = $4
)::bool AS is_first;
