// Package batch models the unit of work assigned to a worker.
// A job has many batches; tracking them separately lets one failed batch be
// retried without redoing the successful ones.
package batch

import (
	"context"
	"time"

	"github.com/EfosaE/tessera-pipeline/domain/job"
)

type Status string

const (
	StatusPending   Status = "PENDING"
	StatusLeased    Status = "LEASED" // claimed by a worker; lease may expire
	StatusCompleted Status = "COMPLETED"
	StatusFailed    Status = "FAILED"
)

type Batch struct {
	ID             string
	JobID          string
	Index          int   // 0-based position within the job
	StartLine      int64 // 1-based, inclusive
	EndLine        int64 // 1-based, inclusive
	Status         Status
	Attempts       int
	WorkerID       string
	LeaseExpiresAt *time.Time
	OutputKey      string
	Counts         job.Counts
}

type Repository interface {
	CreateMany(ctx context.Context, batches []Batch) error

	// ClaimNext atomically leases one PENDING batch (or one whose lease has
	// expired) to workerID. Returns domainerrors.ErrNoWork if none is available.
	// Implementation hint: UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1).
	ClaimNext(ctx context.Context, workerID string, lease time.Duration) (*Batch, error)

	// Complete marks the batch COMPLETED and records its output and counts.
	// It MUST be safe to call twice: applied=false means it was already
	// completed, and the caller must not add counts to the job again.
	Complete(ctx context.Context, id, outputKey string, counts job.Counts) (applied bool, err error)

	ListByJob(ctx context.Context, jobID string) ([]Batch, error)
}
