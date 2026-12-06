package infrastructure

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/EfosaE/tessera-pipeline/domain/dedup"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/internal/db/sqlc"
)

// PgDedupRepo implements dedup.Repository. See ClaimHash in
// internal/db/queries/dedup.sql for the retry-safe query.
type PgDedupRepo struct{ pool *pgxpool.Pool }

func NewPgDedupRepo(pool *pgxpool.Pool) *PgDedupRepo { return &PgDedupRepo{pool: pool} }

func (r *PgDedupRepo) ClaimHash(ctx context.Context, jobID, hash, batchID, docID string) (bool, error) {
	jobUUID, err := parseUUID(jobID)
	if err != nil {
		return false, fmt.Errorf("%w: invalid job ID", domainerrors.ErrInvalidInput)
	}
	batchUUID, err := parseUUID(batchID)
	if err != nil {
		return false, fmt.Errorf("%w: invalid batch ID", domainerrors.ErrInvalidInput)
	}
	isFirst, err := queriesFor(ctx, r.pool).ClaimHash(ctx, sqlc.ClaimHashParams{
		JobID: jobUUID, ContentHash: hash, FirstBatchID: batchUUID, FirstDocID: docID,
	})
	if err != nil {
		return false, fmt.Errorf("claim dedup hash: %w", err)
	}
	return isFirst, nil
}

var _ dedup.Repository = (*PgDedupRepo)(nil)
