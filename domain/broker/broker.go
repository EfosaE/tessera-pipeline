// Package broker is a PLACEHOLDER for Milestone 3 (Kafka task distribution).
// In Milestones 1-2 workers poll Postgres via batch.Repository.ClaimNext, so
// nothing implements these interfaces yet. Keeping the interface here means
// the worker can later switch from "poll the DB" to "consume from Kafka"
// without the processing code changing.
package broker

import "context"

// BatchTask is the message published when a batch is ready. Postgres stays
// the source of truth for status; the message only says "go look at batch X".
type BatchTask struct {
	JobID   string `json:"job_id"`
	BatchID string `json:"batch_id"`
}

type Publisher interface {
	PublishBatch(ctx context.Context, t BatchTask) error
}

type Consumer interface {
	// Consume blocks, calling handle per message. Offset must only be
	// committed after handle returns nil.
	Consume(ctx context.Context, handle func(ctx context.Context, t BatchTask) error) error
}
