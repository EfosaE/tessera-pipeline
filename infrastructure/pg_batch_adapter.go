package infrastructure

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/internal/db/sqlc"
)

// PgBatchRepo implements batch.Repository.
// The two interesting queries (ClaimNextBatch, CompleteBatch) are already
// written in internal/db/queries/batches.sql. Read the comments there.
type PgBatchRepo struct{ pool *pgxpool.Pool }

func NewPgBatchRepo(pool *pgxpool.Pool) *PgBatchRepo { return &PgBatchRepo{pool: pool} }

func (r *PgBatchRepo) CreateMany(ctx context.Context, b []batch.Batch) error {
	for _, item := range b {
		jobID, err := parseUUID(item.JobID)
		if err != nil {
			return fmt.Errorf("parse batch job ID: %w", err)
		}
		if item.Index < 0 || int64(item.Index) > 2147483647 {
			return fmt.Errorf("batch index out of range: %d", item.Index)
		}
		if err := queriesFor(ctx, r.pool).CreateBatch(ctx, sqlc.CreateBatchParams{
			JobID: jobID, BatchIndex: int32(item.Index), StartLine: item.StartLine, EndLine: item.EndLine,
		}); err != nil {
			return fmt.Errorf("create batch %d: %w", item.Index, err)
		}
	}
	return nil
}

func (r *PgBatchRepo) ClaimNext(ctx context.Context, workerID string, lease time.Duration) (*batch.Batch, error) {
	if workerID == "" || lease <= 0 {
		return nil, fmt.Errorf("worker ID and positive lease are required")
	}
	row, err := queriesFor(ctx, r.pool).ClaimNextBatch(ctx, sqlc.ClaimNextBatchParams{
		WorkerID: workerID, LeaseSeconds: lease.Seconds(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domainerrors.ErrNoWork
	}
	if err != nil {
		return nil, fmt.Errorf("claim next batch: %w", err)
	}
	item := toBatch(row)
	return &item, nil
}

func (r *PgBatchRepo) Complete(ctx context.Context, id, outputKey string, c job.Counts) (bool, error) {
	batchID, err := parseUUID(id)
	if err != nil {
		return false, fmt.Errorf("%w: invalid batch ID", domainerrors.ErrInvalidInput)
	}
	rows, err := queriesFor(ctx, r.pool).CompleteBatch(ctx, sqlc.CompleteBatchParams{
		ID: batchID, OutputKey: outputKey, InputCount: c.Input, AcceptedCount: c.Accepted,
		DuplicateCount: c.Duplicate, InvalidCount: c.Invalid, FilteredCount: c.Filtered,
	})
	if err != nil {
		return false, fmt.Errorf("complete batch: %w", err)
	}
	return rows == 1, nil
}

func (r *PgBatchRepo) ListByJob(ctx context.Context, jobID string) ([]batch.Batch, error) {
	id, err := parseUUID(jobID)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid job ID", domainerrors.ErrInvalidInput)
	}
	rows, err := queriesFor(ctx, r.pool).ListBatchesByJob(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("list job batches: %w", err)
	}
	items := make([]batch.Batch, 0, len(rows))
	for _, row := range rows {
		items = append(items, toBatch(row))
	}
	return items, nil
}

func toBatch(row sqlc.Batch) batch.Batch {
	item := batch.Batch{
		ID: uuid.UUID(row.ID.Bytes).String(), JobID: uuid.UUID(row.JobID.Bytes).String(),
		Index: int(row.BatchIndex), StartLine: row.StartLine, EndLine: row.EndLine,
		Status: batch.Status(row.Status), Attempts: int(row.Attempts), WorkerID: row.WorkerID,
		OutputKey: row.OutputKey,
		Counts: job.Counts{Input: row.InputCount, Accepted: row.AcceptedCount,
			Duplicate: row.DuplicateCount, Invalid: row.InvalidCount, Filtered: row.FilteredCount},
	}
	if row.LeaseExpiresAt.Valid {
		leaseExpiresAt := row.LeaseExpiresAt.Time
		item.LeaseExpiresAt = &leaseExpiresAt
	}
	return item
}
