// Package ingest implements Stage A + B: accept an upload, preserve the
// original, create the job, and split it into batches.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/google/uuid"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/dataset"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/domain/storage"
	"github.com/EfosaE/tessera-pipeline/domain/txmanager"
	"github.com/EfosaE/tessera-pipeline/service/batching"
)

type Service struct {
	datasets dataset.Repository
	jobs     job.Repository
	batches  batch.Repository
	store    storage.ObjectStore
	tx       txmanager.TxManager
}

type StagedUpload struct {
	ID       string `json:"upload_id"`
	Filename string `json:"filename"`
}

func New(d dataset.Repository, j job.Repository, b batch.Repository, s storage.ObjectStore, tx txmanager.TxManager) *Service {
	return &Service{datasets: d, jobs: j, batches: b, store: s, tx: tx}
}

// StageUpload stores a file without creating a dataset or starting processing.
func (s *Service) StageUpload(ctx context.Context, filename string, r io.Reader) (*StagedUpload, error) {
	if strings.TrimSpace(filename) == "" {
		return nil, fmt.Errorf("%w: filename is required", domainerrors.ErrInvalidInput)
	}
	if r == nil {
		return nil, fmt.Errorf("%w: upload body is required", domainerrors.ErrInvalidInput)
	}
	uploadID, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("generate upload ID: %w", err)
	}
	id := uploadID.String()
	key := stagedUploadKey(id)
	counter := &lineCounter{reader: r}
	if err := s.store.Put(ctx, key, counter); err != nil {
		return nil, fmt.Errorf("store staged upload: %w", err)
	}
	if counter.bytesRead == 0 {
		if err := s.store.Delete(ctx, key); err != nil {
			return nil, errors.Join(fmt.Errorf("%w: upload must not be empty", domainerrors.ErrInvalidInput), fmt.Errorf("remove empty staged upload: %w", err))
		}
		return nil, fmt.Errorf("%w: upload must not be empty", domainerrors.ErrInvalidInput)
	}

	upload := &dataset.UploadMetadata{
		ID:       id,
		Filename: filename,
		RawKey:   key,
	}
	if err := s.datasets.CreateUpload(ctx, upload); err != nil {
		if cleanupErr := s.store.Delete(ctx, key); cleanupErr != nil {
			return nil, errors.Join(fmt.Errorf("create upload metadata: %w", err), fmt.Errorf("remove staged upload after metadata failure: %w", cleanupErr))
		}
		return nil, fmt.Errorf("create upload metadata: %w", err)
	}
	return &StagedUpload{ID: id, Filename: filename}, nil
}

// ProcessUpload submits a previously staged upload. Successful submissions
// are recorded so retrying the process request returns the same job.
func (s *Service) ProcessUpload(ctx context.Context, id string, cfg job.ProcessingConfig) (*job.Job, error) {
	uploadID, err := uuid.Parse(id)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid upload ID: %v", domainerrors.ErrInvalidInput, err)
	}
	id = uploadID.String()
	upload, err := s.datasets.GetUpload(ctx, id)
	if err != nil {
		return nil, err
	}
	if upload.JobID != nil {
		j, err := s.jobs.GetByID(ctx, *upload.JobID)
		if err != nil {
			return nil, fmt.Errorf("get processed upload job: %w", err)
		}
		if err := s.store.Delete(ctx, upload.RawKey); err != nil {
			return nil, fmt.Errorf("remove processed upload: %w", err)
		}
		return j, nil
	}

	raw, err := s.store.Get(ctx, upload.RawKey)
	if err != nil {
		return nil, err
	}
	j, submitErr := s.Submit(ctx, upload.Filename, raw, cfg)
	closeErr := raw.Close()
	if submitErr != nil {
		if closeErr != nil {
			return nil, errors.Join(submitErr, fmt.Errorf("close staged upload: %w", closeErr))
		}
		return nil, submitErr
	}

	if err := s.datasets.SetUploadJob(ctx, id, j.ID); err != nil {
		if closeErr != nil {
			return nil, errors.Join(fmt.Errorf("record processed upload job: %w", err), fmt.Errorf("close staged upload: %w", closeErr))
		}
		return nil, fmt.Errorf("record processed upload job: %w", err)
	}
	if err := s.store.Delete(ctx, upload.RawKey); err != nil {
		if closeErr != nil {
			return nil, errors.Join(fmt.Errorf("remove processed upload: %w", err), fmt.Errorf("close staged upload: %w", closeErr))
		}
		return nil, fmt.Errorf("remove processed upload: %w", err)
	}
	if closeErr != nil {
		return j, fmt.Errorf("close staged upload: %w", closeErr)
	}
	return j, nil
}

// Submit takes ownership of an upload and returns a QUEUED job.
func (s *Service) Submit(ctx context.Context, filename string, r io.Reader, cfg job.ProcessingConfig) (*job.Job, error) {
	if strings.TrimSpace(filename) == "" {
		return nil, fmt.Errorf("%w: filename is required", domainerrors.ErrInvalidInput)
	}
	if r == nil {
		return nil, fmt.Errorf("%w: upload body is required", domainerrors.ErrInvalidInput)
	}
	if cfg.BatchSize <= 0 {
		return nil, fmt.Errorf("%w: batch size must be positive", domainerrors.ErrInvalidInput)
	}

	datasetUUID, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("generate dataset ID: %w", err)
	}
	datasetID := datasetUUID.String()
	jobUUID, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("generate job ID: %w", err)
	}
	jobID := jobUUID.String()

	counter := &lineCounter{reader: r}
	objectKey := "datasets/" + datasetID + "/raw/" + safeFilename(filename)
	if err := s.store.Put(ctx, objectKey, counter); err != nil {
		return nil, fmt.Errorf("store original dataset: %w", err)
	}
	totalLines := counter.lines()
	if totalLines == 0 {
		return nil, fmt.Errorf("%w: dataset must contain at least one line", domainerrors.ErrInvalidInput)
	}

	ranges, err := batching.Split(totalLines, cfg.BatchSize)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", domainerrors.ErrInvalidInput, err)
	}

	d := &dataset.Dataset{
		ID:               datasetID,
		Name:             filename,
		OriginalFilename: filename,
		OriginalKey:      objectKey,
		TotalDocuments:   totalLines,
	}
	j := &job.Job{
		ID:        jobID,
		DatasetID: datasetID,
		Status:    job.StatusAccepted,
		Config:    cfg,
		Counts:    job.Counts{Input: totalLines},
		Version:   1,
	}

	newBatches := make([]batch.Batch, len(ranges))
	for i, span := range ranges {
		newBatches[i] = batch.Batch{
			JobID:     jobID,
			Index:     span.Index,
			StartLine: span.StartLine,
			EndLine:   span.EndLine,
			Status:    batch.StatusPending,
		}
	}

	err = s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := s.datasets.Create(txCtx, d); err != nil {
			return fmt.Errorf("create dataset: %w", err)
		}
		if err := s.jobs.Create(txCtx, j); err != nil {
			return fmt.Errorf("create job: %w", err)
		}
		if err := s.batches.CreateMany(txCtx, newBatches); err != nil {
			return fmt.Errorf("create batches: %w", err)
		}
		if err := s.jobs.UpdateStatus(txCtx, j.ID, job.StatusQueued); err != nil {
			return fmt.Errorf("queue job: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("submit dataset: %w", err)
	}

	j.Status = job.StatusQueued
	return j, nil
}

type lineCounter struct {
	reader    io.Reader
	bytesRead int64
	newlines  int64
	lastByte  byte
}

func (c *lineCounter) Read(p []byte) (int, error) {
	n, err := c.reader.Read(p)
	for _, b := range p[:n] {
		if b == '\n' {
			c.newlines++
		}
		c.lastByte = b
	}
	c.bytesRead += int64(n)
	return n, err
}

func (c *lineCounter) lines() int64 {
	lines := c.newlines
	if c.bytesRead > 0 && c.lastByte != '\n' {
		lines++
	}
	return lines
}

func safeFilename(filename string) string {
	filename = strings.ReplaceAll(filename, `\`, "/")
	filename = path.Base(filename)
	if filename == "." || filename == ".." {
		return "upload"
	}
	return filename
}

func stagedUploadKey(id string) string {
	return "uploads/" + id + "/raw"
}
