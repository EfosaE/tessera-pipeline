// Package job implements Stage E: job status, aggregation and reporting.
package job

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	domainjob "github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/domain/storage"
)

type Service struct {
	jobs    domainjob.Repository
	batches batch.Repository
	store   storage.ObjectStore
}

func New(j domainjob.Repository, b batch.Repository, s storage.ObjectStore) *Service {
	return &Service{jobs: j, batches: b, store: s}
}

// Get returns the job and its current status/counts.
func (s *Service) Get(ctx context.Context, id string) (*domainjob.Job, error) {
	return s.jobs.GetByID(ctx, id)
}

// Report builds the processing report for a job.
func (s *Service) Report(ctx context.Context, id string) (*domainjob.Report, error) {
	j, err := s.jobs.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if j.Status != domainjob.StatusCompleted || !j.Counts.Balanced() {
		return nil, fmt.Errorf("%w: job is not complete or counts are unbalanced", domainerrors.ErrConflict)
	}
	items, err := s.batches.ListByJob(ctx, j.ID)
	if err != nil {
		return nil, fmt.Errorf("list report batches: %w", err)
	}
	keys := make([]string, 0, len(items))
	for _, item := range items {
		if item.OutputKey != "" {
			keys = append(keys, item.OutputKey)
		}
	}
	return &domainjob.Report{
		JobID: j.ID, DatasetVersion: j.Version, Counts: j.Counts,
		Config: j.Config, OutputKeys: keys, Status: j.Status,
	}, nil
}

// Output streams the processed JSONL for a completed job.
func (s *Service) Output(ctx context.Context, id string) (io.ReadCloser, error) {
	j, err := s.jobs.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if j.Status != domainjob.StatusCompleted || !j.Counts.Balanced() {
		return nil, fmt.Errorf("%w: job output is not ready", domainerrors.ErrConflict)
	}
	items, err := s.batches.ListByJob(ctx, j.ID)
	if err != nil {
		return nil, fmt.Errorf("list output batches: %w", err)
	}
	readers := make([]io.Reader, 0, len(items))
	closers := make([]io.Closer, 0, len(items))
	for _, item := range items {
		if item.OutputKey == "" {
			continue
		}
		part, err := s.store.Get(ctx, item.OutputKey)
		if err != nil {
			closeErr := closeAll(closers)
			return nil, errors.Join(fmt.Errorf("get output part %d: %w", item.Index, err), closeErr)
		}
		readers = append(readers, part)
		closers = append(closers, part)
	}
	if len(readers) == 0 {
		return io.NopCloser(strings.NewReader("")), nil
	}
	return &outputReader{Reader: io.MultiReader(readers...), closers: closers}, nil
}

// FinaliseIfDone marks the job COMPLETED once every batch is COMPLETED.
func (s *Service) FinaliseIfDone(ctx context.Context, jobID string) error {
	return s.jobs.FinaliseIfDone(ctx, jobID)
}

type outputReader struct {
	io.Reader
	closers []io.Closer
}

func (r *outputReader) Close() error { return closeAll(r.closers) }

func closeAll(closers []io.Closer) error {
	var closeErr error
	for _, closer := range closers {
		closeErr = errors.Join(closeErr, closer.Close())
	}
	return closeErr
}
