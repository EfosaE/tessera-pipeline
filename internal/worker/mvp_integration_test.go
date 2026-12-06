package worker

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/dataset"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/infrastructure"
	"github.com/EfosaE/tessera-pipeline/service/ingest"
	jobservice "github.com/EfosaE/tessera-pipeline/service/job"
	"github.com/EfosaE/tessera-pipeline/test/fakes"
)

func TestMVPIngestWorkerReportFlow(t *testing.T) {
	ctx := context.Background()
	store, err := infrastructure.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	datasets := &mvpDatasets{}
	jobs := fakes.NewJobRepo()
	batches := &mvpBatches{}
	deduper := &workerDedup{claims: make(map[string]string)}
	tx := workerTx{}
	ingestService := ingest.New(datasets, jobs, batches, store, tx)
	source := "{\"id\":\"one\",\"text\":\"A useful training record\"}\n" +
		"{\"id\":\"short\",\"text\":\"tiny\"}\n" +
		"not json\n" +
		"{\"id\":\"duplicate\",\"text\":\"A  useful training record\"}\n"
	submitted, err := ingestService.Submit(ctx, "sample.jsonl", strings.NewReader(source), job.ProcessingConfig{
		MinLength: 8, BatchSize: 2, NormaliseWhitespace: true,
	})
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if submitted.Status != job.StatusQueued || len(batches.items) != 2 {
		t.Fatalf("submitted status/batches = %q/%d", submitted.Status, len(batches.items))
	}

	runner := &Runner{
		Jobs: jobs, Datasets: datasets, Batches: batches, Dedup: deduper,
		Store: store, Tx: tx, Log: zerolog.New(io.Discard),
	}
	for {
		item, err := batches.ClaimNext(ctx, "worker-1", time.Minute)
		if err != nil {
			break
		}
		if err := runner.processBatch(ctx, item); err != nil {
			t.Fatalf("processBatch(%d) error = %v", item.Index, err)
		}
	}

	service := jobservice.New(jobs, batches, store)
	finalJob, err := service.Get(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantCounts := job.Counts{Input: 4, Accepted: 1, Duplicate: 1, Invalid: 1, Filtered: 1}
	if finalJob.Status != job.StatusCompleted || finalJob.Counts != wantCounts {
		t.Fatalf("completed job = status %q counts %+v, want completed %+v", finalJob.Status, finalJob.Counts, wantCounts)
	}
	report, err := service.Report(ctx, submitted.ID)
	if err != nil {
		t.Fatalf("Report() error = %v", err)
	}
	if len(report.OutputKeys) != 2 {
		t.Fatalf("report output keys = %v, want two batch parts", report.OutputKeys)
	}
	output, err := service.Output(ctx, submitted.ID)
	if err != nil {
		t.Fatalf("Output() error = %v", err)
	}
	defer output.Close()
	processed, err := io.ReadAll(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(processed) != "{\"id\":\"one\",\"text\":\"A useful training record\"}\n" {
		t.Fatalf("processed output = %q", processed)
	}
}

type mvpDatasets struct{ item *dataset.Dataset }

func (r *mvpDatasets) Create(_ context.Context, item *dataset.Dataset) error {
	copy := *item
	r.item = &copy
	return nil
}
func (r *mvpDatasets) GetByID(_ context.Context, id string) (*dataset.Dataset, error) {
	if r.item == nil || r.item.ID != id {
		return nil, domainerrors.ErrNotFound
	}
	return r.item, nil
}
func (*mvpDatasets) CreateUpload(context.Context, *dataset.UploadMetadata) error { return nil }
func (*mvpDatasets) GetUpload(context.Context, string) (*dataset.UploadMetadata, error) {
	return nil, domainerrors.ErrNotFound
}
func (*mvpDatasets) SetUploadJob(context.Context, string, string) error { return nil }

type mvpBatches struct{ items []batch.Batch }

func (r *mvpBatches) CreateMany(_ context.Context, items []batch.Batch) error {
	r.items = make([]batch.Batch, len(items))
	for index := range items {
		r.items[index] = items[index]
		r.items[index].ID = fmt.Sprintf("batch-%d", index)
	}
	return nil
}
func (r *mvpBatches) ClaimNext(_ context.Context, _ string, _ time.Duration) (*batch.Batch, error) {
	for index := range r.items {
		if r.items[index].Status == batch.StatusPending {
			r.items[index].Status = batch.StatusLeased
			claimed := r.items[index]
			return &claimed, nil
		}
	}
	return nil, domainerrors.ErrNoWork
}
func (r *mvpBatches) Complete(_ context.Context, id, key string, counts job.Counts) (bool, error) {
	for index := range r.items {
		item := &r.items[index]
		if item.ID != id {
			continue
		}
		if item.Status == batch.StatusCompleted {
			return false, nil
		}
		item.Status = batch.StatusCompleted
		item.OutputKey = key
		item.Counts = counts
		return true, nil
	}
	return false, domainerrors.ErrNotFound
}
func (r *mvpBatches) ListByJob(_ context.Context, jobID string) ([]batch.Batch, error) {
	items := make([]batch.Batch, 0, len(r.items))
	for _, item := range r.items {
		if item.JobID == jobID {
			items = append(items, item)
		}
	}
	return items, nil
}
