package job

import "context"

type Repository interface {
	Create(ctx context.Context, j *Job) error
	GetByID(ctx context.Context, id string) (*Job, error)
	UpdateStatus(ctx context.Context, id string, status Status) error
	FinaliseIfDone(ctx context.Context, id string) error
	// AddCounts adds to the job's running totals. It must be called in the
	// same transaction as batch.Repository.Complete, otherwise a crash between
	// the two calls corrupts the totals.
	AddCounts(ctx context.Context, id string, delta Counts) error
}
