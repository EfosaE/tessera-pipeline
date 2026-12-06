// Package dedup is the shared place workers check content hashes.
// Documents in different batches (handled by different workers) can be
// duplicates of each other, so the check cannot be a per-worker in-memory map.
package dedup

import "context"

type Repository interface {
	// ClaimHash reports whether this document is the FIRST holder of the hash
	// within the job. Implementation: INSERT ... ON CONFLICT DO NOTHING.
	//
	// Retry subtlety: if a batch is retried after a crash, its earlier run
	// may already have inserted hashes. The retry must NOT see its own
	// documents as duplicates, so a conflict where the existing row has the
	// same (batchID, docID) must also return true.
	ClaimHash(ctx context.Context, jobID, hash, batchID, docID string) (isFirst bool, err error)
}
