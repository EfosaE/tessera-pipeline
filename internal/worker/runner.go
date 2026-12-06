// Package worker is the loop an independent worker process runs.
// Milestone 2: poll Postgres for batches. Milestone 3: the same
// processBatch is called from a Kafka consumer instead of the poll loop.
package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/dataset"
	"github.com/EfosaE/tessera-pipeline/domain/dedup"
	"github.com/EfosaE/tessera-pipeline/domain/document"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/domain/storage"
	"github.com/EfosaE/tessera-pipeline/domain/txmanager"
	"github.com/EfosaE/tessera-pipeline/service/processing"
)

type Runner struct {
	WorkerID     string
	PollInterval time.Duration
	Lease        time.Duration

	Jobs     job.Repository
	Datasets dataset.Repository
	Batches  batch.Repository
	Dedup    dedup.Repository
	Store    storage.ObjectStore
	Tx       txmanager.TxManager
	Log      zerolog.Logger
}

// Run claims and processes batches until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) error {
	r.Log.Info().Str("worker_id", r.WorkerID).Msg("worker started")
	for {
		if ctx.Err() != nil {
			r.Log.Info().Msg("worker stopping")
			return nil
		}

		b, err := r.Batches.ClaimNext(ctx, r.WorkerID, r.Lease)
		switch {
		case err == nil:
			if perr := r.processBatch(ctx, b); perr != nil {
				r.Log.Error().Err(perr).Str("batch_id", b.ID).Msg("batch failed")
				// TODO(M4): bounded retries + dead-letter after N attempts.
			}
			continue // look for more work immediately
		case errors.Is(err, domainerrors.ErrNoWork):
			// normal: idle
		default:
			r.Log.Error().Err(err).Msg("claim failed")
		}

		select {
		case <-ctx.Done():
		case <-time.After(r.PollInterval):
		}
	}
}

func (r *Runner) processBatch(ctx context.Context, b *batch.Batch) error {
	if b == nil || b.StartLine < 1 || b.EndLine < b.StartLine {
		return fmt.Errorf("invalid batch line range")
	}
	j, err := r.Jobs.GetByID(ctx, b.JobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	d, err := r.Datasets.GetByID(ctx, j.DatasetID)
	if err != nil {
		return fmt.Errorf("get dataset: %w", err)
	}
	raw, err := r.Store.Get(ctx, d.OriginalKey)
	if err != nil {
		return fmt.Errorf("get original dataset: %w", err)
	}
	defer raw.Close()

	scanner := bufio.NewScanner(raw)
	scanner.Buffer(make([]byte, 64*1024), 64*1024*1024)
	processor := processing.New(j.Config)
	var output bytes.Buffer
	counts := job.Counts{}
	var lineNumber int64
	for scanner.Scan() {
		lineNumber++
		if lineNumber < b.StartLine {
			continue
		}
		if lineNumber > b.EndLine {
			break
		}
		counts.Input++
		record, parseErr := processing.ParseLine(scanner.Bytes())
		if parseErr != nil {
			counts.Invalid++
			continue
		}
		result := processor.Process(record)
		switch result.Outcome {
		case document.OutcomeInvalid:
			counts.Invalid++
		case document.OutcomeFiltered:
			counts.Filtered++
		case document.OutcomeAccepted:
			first, err := r.Dedup.ClaimHash(ctx, j.ID, result.Hash, b.ID, result.Record.ID)
			if err != nil {
				return fmt.Errorf("claim document hash: %w", err)
			}
			if !first {
				counts.Duplicate++
				continue
			}
			encoded, err := json.Marshal(result.Record)
			if err != nil {
				return fmt.Errorf("encode processed record: %w", err)
			}
			if _, err := output.Write(encoded); err != nil {
				return fmt.Errorf("buffer processed record: %w", err)
			}
			if err := output.WriteByte('\n'); err != nil {
				return fmt.Errorf("buffer processed record: %w", err)
			}
			counts.Accepted++
		default:
			return fmt.Errorf("unexpected processing outcome %q", result.Outcome)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan original dataset: %w", err)
	}
	if counts.Input != b.EndLine-b.StartLine+1 {
		return fmt.Errorf("batch line range expected %d records, read %d", b.EndLine-b.StartLine+1, counts.Input)
	}
	if !counts.Balanced() {
		return fmt.Errorf("batch counts are unbalanced: %+v", counts)
	}

	outputKey := fmt.Sprintf("datasets/%s/processed/%s/part-%06d.jsonl", j.DatasetID, j.ID, b.Index)
	if err := r.Store.Put(ctx, outputKey, &output); err != nil {
		return fmt.Errorf("store processed batch: %w", err)
	}
	return r.Tx.WithinTx(ctx, func(txCtx context.Context) error {
		applied, err := r.Batches.Complete(txCtx, b.ID, outputKey, counts)
		if err != nil {
			return fmt.Errorf("complete batch: %w", err)
		}
		if applied {
			if err := r.Jobs.UpdateStatus(txCtx, j.ID, job.StatusRunning); err != nil {
				return fmt.Errorf("mark job running: %w", err)
			}
			if err := r.Jobs.AddCounts(txCtx, j.ID, counts); err != nil {
				return fmt.Errorf("add job counts: %w", err)
			}
		}
		if err := r.Jobs.FinaliseIfDone(txCtx, j.ID); err != nil {
			return fmt.Errorf("finalise job: %w", err)
		}
		return nil
	})
}
