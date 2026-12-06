// Package fakes holds in-memory implementations of domain interfaces for
// unit tests (same convention as credora's test/fakes).
package fakes

import (
	"context"
	"sync"

	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
)

type JobRepo struct {
	mu   sync.Mutex
	Jobs map[string]*job.Job
}

func NewJobRepo() *JobRepo { return &JobRepo{Jobs: map[string]*job.Job{}} }

func (f *JobRepo) Create(_ context.Context, j *job.Job) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Jobs[j.ID] = j
	return nil
}

func (f *JobRepo) GetByID(_ context.Context, id string) (*job.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.Jobs[id]
	if !ok {
		return nil, domainerrors.ErrNotFound
	}
	return j, nil
}

func (f *JobRepo) UpdateStatus(_ context.Context, id string, s job.Status) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.Jobs[id]
	if !ok {
		return domainerrors.ErrNotFound
	}
	j.Status = s
	return nil
}

func (f *JobRepo) AddCounts(_ context.Context, id string, d job.Counts) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.Jobs[id]
	if !ok {
		return domainerrors.ErrNotFound
	}
	j.Counts.Accepted += d.Accepted
	j.Counts.Duplicate += d.Duplicate
	j.Counts.Invalid += d.Invalid
	j.Counts.Filtered += d.Filtered
	return nil
}

func (f *JobRepo) FinaliseIfDone(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.Jobs[id]
	if !ok {
		return domainerrors.ErrNotFound
	}
	if j.Status == job.StatusRunning && j.Counts.Balanced() {
		j.Status = job.StatusCompleted
	}
	return nil
}
