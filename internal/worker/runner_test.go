package worker

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/dataset"
	"github.com/EfosaE/tessera-pipeline/domain/dedup"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/domain/txmanager"
	"github.com/EfosaE/tessera-pipeline/infrastructure"
)

func TestProcessBatchEndToEnd(t *testing.T) {
	ctx := context.Background()
	store, err := infrastructure.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const datasetID = "dataset-1"
	const jobID = "job-1"
	const sourceKey = "datasets/dataset-1/raw/input.jsonl"
	source := "{\"id\":\"first\",\"text\":\"A useful training document\"}\n" +
		"{\"id\":\"second\",\"text\":\"A  useful training document\"}\n" +
		"not json\n" +
		"{\"id\":\"short\",\"text\":\"tiny\"}\n"
	if err := store.Put(ctx, sourceKey, strings.NewReader(source)); err != nil {
		t.Fatal(err)
	}

	jobs := &workerJobs{job: &job.Job{
		ID: jobID, DatasetID: datasetID, Status: job.StatusQueued,
		Counts: job.Counts{Input: 4},
		Config: job.ProcessingConfig{MinLength: 8, NormaliseWhitespace: true},
	}}
	batches := &workerBatches{pending: 1}
	deduper := &workerDedup{claims: make(map[string]string)}
	runner := &Runner{
		Jobs: jobs, Datasets: workerDatasets{dataset: &dataset.Dataset{ID: datasetID, OriginalKey: sourceKey}},
		Batches: batches, Dedup: deduper, Store: store, Tx: workerTx{}, Log: zerolog.New(io.Discard),
	}
	b := &batch.Batch{ID: "batch-1", JobID: jobID, Index: 0, StartLine: 1, EndLine: 4}

	if err := runner.processBatch(ctx, b); err != nil {
		t.Fatalf("processBatch() error = %v", err)
	}

	wantCounts := job.Counts{Input: 4, Accepted: 1, Duplicate: 1, Invalid: 1, Filtered: 1}
	if batches.completedCounts != wantCounts {
		t.Fatalf("batch counts = %+v, want %+v", batches.completedCounts, wantCounts)
	}
	if jobs.job.Counts != wantCounts {
		t.Fatalf("job counts = %+v, want %+v", jobs.job.Counts, wantCounts)
	}
	if jobs.job.Status != job.StatusCompleted {
		t.Fatalf("job status = %q, want %q", jobs.job.Status, job.StatusCompleted)
	}
	if batches.outputKey != "datasets/dataset-1/processed/job-1/part-000000.jsonl" {
		t.Fatalf("output key = %q", batches.outputKey)
	}
	output, err := store.Get(ctx, batches.outputKey)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	got, err := io.ReadAll(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "{\"id\":\"first\",\"text\":\"A useful training document\"}\n" {
		t.Fatalf("output = %q", got)
	}
}

type workerDatasets struct{ dataset *dataset.Dataset }

func (r workerDatasets) Create(context.Context, *dataset.Dataset) error { return nil }
func (r workerDatasets) GetByID(context.Context, string) (*dataset.Dataset, error) {
	return r.dataset, nil
}
func (workerDatasets) CreateUpload(context.Context, *dataset.UploadMetadata) error { return nil }
func (workerDatasets) GetUpload(context.Context, string) (*dataset.UploadMetadata, error) {
	return nil, nil
}
func (workerDatasets) SetUploadJob(context.Context, string, string) error { return nil }

type workerJobs struct{ job *job.Job }

func (r *workerJobs) Create(context.Context, *job.Job) error            { return nil }
func (r *workerJobs) GetByID(context.Context, string) (*job.Job, error) { return r.job, nil }
func (r *workerJobs) UpdateStatus(_ context.Context, _ string, status job.Status) error {
	r.job.Status = status
	return nil
}
func (r *workerJobs) AddCounts(_ context.Context, _ string, counts job.Counts) error {
	r.job.Counts.Accepted += counts.Accepted
	r.job.Counts.Duplicate += counts.Duplicate
	r.job.Counts.Invalid += counts.Invalid
	r.job.Counts.Filtered += counts.Filtered
	return nil
}
func (r *workerJobs) FinaliseIfDone(context.Context, string) error {
	if r.job.Status == job.StatusRunning && r.job.Counts.Balanced() {
		r.job.Status = job.StatusCompleted
	}
	return nil
}

type workerBatches struct {
	pending         int
	outputKey       string
	completedCounts job.Counts
}

func (r *workerBatches) CreateMany(context.Context, []batch.Batch) error { return nil }
func (r *workerBatches) ClaimNext(context.Context, string, time.Duration) (*batch.Batch, error) {
	return nil, nil
}
func (r *workerBatches) Complete(_ context.Context, _ string, key string, counts job.Counts) (bool, error) {
	r.outputKey = key
	r.completedCounts = counts
	r.pending = 0
	return true, nil
}
func (*workerBatches) ListByJob(context.Context, string) ([]batch.Batch, error) { return nil, nil }

type workerDedup struct{ claims map[string]string }

func (r *workerDedup) ClaimHash(_ context.Context, _, hash, batchID, docID string) (bool, error) {
	if owner, ok := r.claims[hash]; ok {
		return owner == batchID+":"+docID, nil
	}
	r.claims[hash] = batchID + ":" + docID
	return true, nil
}

var _ dedup.Repository = (*workerDedup)(nil)
var _ txmanager.TxManager = workerTx{}

type workerTx struct{}

func (workerTx) WithinTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }
