package job

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	domainjob "github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/infrastructure"
)

func TestReportAndOutputForCompletedJob(t *testing.T) {
	ctx := context.Background()
	store, err := infrastructure.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for key, data := range map[string]string{
		"part-0": "{\"id\":\"one\"}\n",
		"part-1": "{\"id\":\"two\"}\n",
	} {
		if err := store.Put(ctx, key, strings.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	currentJob := &domainjob.Job{
		ID: "job-1", Status: domainjob.StatusCompleted,
		Counts: domainjob.Counts{Input: 2, Accepted: 2},
		Config: domainjob.ProcessingConfig{BatchSize: 1}, Version: 1,
	}
	batches := serviceBatches{items: []batch.Batch{
		{Index: 0, OutputKey: "part-0"},
		{Index: 1, OutputKey: "part-1"},
	}}
	svc := New(serviceJobs{current: currentJob}, batches, store)

	report, err := svc.Report(ctx, currentJob.ID)
	if err != nil {
		t.Fatalf("Report() error = %v", err)
	}
	if len(report.OutputKeys) != 2 || report.OutputKeys[0] != "part-0" || report.OutputKeys[1] != "part-1" {
		t.Fatalf("report output keys = %v", report.OutputKeys)
	}
	output, err := svc.Output(ctx, currentJob.ID)
	if err != nil {
		t.Fatalf("Output() error = %v", err)
	}
	defer output.Close()
	got, err := io.ReadAll(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "{\"id\":\"one\"}\n{\"id\":\"two\"}\n" {
		t.Fatalf("output = %q", got)
	}
}

func TestReportAndOutputRejectIncompleteJob(t *testing.T) {
	currentJob := &domainjob.Job{ID: "job-1", Status: domainjob.StatusQueued, Counts: domainjob.Counts{Input: 1}}
	svc := New(serviceJobs{current: currentJob}, serviceBatches{}, nil)
	if _, err := svc.Report(context.Background(), currentJob.ID); err == nil || !errors.Is(err, domainerrors.ErrConflict) {
		t.Fatalf("Report() error = %v, want conflict", err)
	}
	if _, err := svc.Output(context.Background(), currentJob.ID); err == nil || !errors.Is(err, domainerrors.ErrConflict) {
		t.Fatalf("Output() error = %v, want conflict", err)
	}
}

type serviceJobs struct{ current *domainjob.Job }

func (r serviceJobs) Create(context.Context, *domainjob.Job) error               { return nil }
func (r serviceJobs) GetByID(context.Context, string) (*domainjob.Job, error)    { return r.current, nil }
func (serviceJobs) UpdateStatus(context.Context, string, domainjob.Status) error { return nil }
func (serviceJobs) AddCounts(context.Context, string, domainjob.Counts) error    { return nil }
func (serviceJobs) FinaliseIfDone(context.Context, string) error                 { return nil }

type serviceBatches struct{ items []batch.Batch }

func (serviceBatches) CreateMany(context.Context, []batch.Batch) error { return nil }
func (serviceBatches) ClaimNext(context.Context, string, time.Duration) (*batch.Batch, error) {
	return nil, nil
}
func (serviceBatches) Complete(context.Context, string, string, domainjob.Counts) (bool, error) {
	return false, nil
}
func (r serviceBatches) ListByJob(context.Context, string) ([]batch.Batch, error) {
	return r.items, nil
}
