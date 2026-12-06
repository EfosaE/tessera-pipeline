package ingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/EfosaE/tessera-pipeline/domain/batch"
	"github.com/EfosaE/tessera-pipeline/domain/dataset"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
)

func TestSubmitStreamsAndCreatesQueuedJobAndBatches(t *testing.T) {
	content := "{\"id\":1}\r\n{\"id\":2}\r\n{\"id\":3}"
	datasets := &submitDatasetRepo{}
	jobs := &submitJobRepo{}
	batches := &submitBatchRepo{}
	store := &submitObjectStore{}
	svc := New(datasets, jobs, batches, store, submitTxManager{})

	got, err := svc.Submit(context.Background(), `folder\reviews.jsonl`, strings.NewReader(content), job.ProcessingConfig{BatchSize: 2})
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if got.Status != job.StatusQueued {
		t.Fatalf("status = %q, want %q", got.Status, job.StatusQueued)
	}
	if got.Counts.Input != 3 {
		t.Fatalf("input count = %d, want 3", got.Counts.Input)
	}
	if got.ID == "" || got.DatasetID == "" || datasets.created.ID != got.DatasetID {
		t.Fatalf("job/dataset IDs were not connected: job=%+v dataset=%+v", got, datasets.created)
	}
	if datasets.created.OriginalFilename != `folder\reviews.jsonl` {
		t.Fatalf("original filename = %q", datasets.created.OriginalFilename)
	}
	if datasets.created.OriginalKey != "datasets/"+got.DatasetID+"/raw/reviews.jsonl" {
		t.Fatalf("original key = %q", datasets.created.OriginalKey)
	}
	if !bytes.Equal(store.content, []byte(content)) {
		t.Fatalf("stored content = %q, want original upload %q", store.content, content)
	}
	if len(batches.created) != 2 {
		t.Fatalf("created %d batches, want 2", len(batches.created))
	}
	wantRanges := [][2]int64{{1, 2}, {3, 3}}
	for i, created := range batches.created {
		if created.JobID != got.ID || created.Index != i ||
			created.StartLine != wantRanges[i][0] || created.EndLine != wantRanges[i][1] ||
			created.Status != batch.StatusPending {
			t.Errorf("batch %d = %+v, want job %q range %v status %q", i, created, got.ID, wantRanges[i], batch.StatusPending)
		}
	}
	if jobs.created.Status != job.StatusAccepted || jobs.updatedStatus != job.StatusQueued {
		t.Fatalf("job persistence statuses: created=%q updated=%q", jobs.created.Status, jobs.updatedStatus)
	}
}

func TestSubmitRejectsInvalidInput(t *testing.T) {
	store := &submitObjectStore{}
	svc := New(&submitDatasetRepo{}, &submitJobRepo{}, &submitBatchRepo{}, store, submitTxManager{})

	for _, tc := range []struct {
		name     string
		filename string
		reader   io.Reader
		cfg      job.ProcessingConfig
	}{
		{name: "missing filename", reader: strings.NewReader("line\n"), cfg: job.ProcessingConfig{BatchSize: 1}},
		{name: "missing reader", filename: "data.jsonl", cfg: job.ProcessingConfig{BatchSize: 1}},
		{name: "invalid batch size", filename: "data.jsonl", reader: strings.NewReader("line\n")},
		{name: "empty dataset", filename: "data.jsonl", reader: strings.NewReader(""), cfg: job.ProcessingConfig{BatchSize: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := svc.Submit(context.Background(), tc.filename, tc.reader, tc.cfg)
			if err == nil {
				t.Fatal("Submit() error = nil, want validation error")
			}
		})
	}
	if store.putCalls != 1 {
		t.Fatalf("Put called %d times, want only for the empty dataset", store.putCalls)
	}
}

func TestStageUploadDoesNotCreateJobUntilProcessed(t *testing.T) {
	content := "{\"id\":1}\n{\"id\":2}\n"
	datasets := &submitDatasetRepo{}
	jobs := &submitJobRepo{}
	batches := &submitBatchRepo{}
	store := &submitObjectStore{objects: make(map[string][]byte)}
	svc := New(datasets, jobs, batches, store, submitTxManager{})

	upload, err := svc.StageUpload(context.Background(), "reviews.jsonl", strings.NewReader(content))
	if err != nil {
		t.Fatalf("StageUpload() error = %v", err)
	}
	if upload.ID == "" || upload.Filename != "reviews.jsonl" {
		t.Fatalf("staged upload = %+v", upload)
	}
	if datasets.created != nil || datasets.upload == nil || jobs.created != nil || len(batches.created) != 0 {
		t.Fatal("staging must not enter the ingest pipeline")
	}
	if datasets.upload.ID != upload.ID || datasets.upload.Filename != upload.Filename ||
		datasets.upload.RawKey != stagedUploadKey(upload.ID) || datasets.upload.JobID != nil {
		t.Fatalf("upload metadata stored in repository = %+v", datasets.upload)
	}
	if !bytes.Equal(store.objects[stagedUploadKey(upload.ID)], []byte(content)) {
		t.Fatal("staged file was not stored")
	}
	if len(store.objects) != 1 {
		t.Fatal("upload metadata should not be stored in object storage")
	}

	got, err := svc.ProcessUpload(context.Background(), upload.ID, job.ProcessingConfig{BatchSize: 1})
	if err != nil {
		t.Fatalf("ProcessUpload() error = %v", err)
	}
	if got.Status != job.StatusQueued || got.Counts.Input != 2 {
		t.Fatalf("processed job = %+v", got)
	}
	if _, ok := store.objects[stagedUploadKey(upload.ID)]; ok {
		t.Fatal("staged file should be removed after successful processing")
	}

	again, err := svc.ProcessUpload(context.Background(), upload.ID, job.ProcessingConfig{BatchSize: 1})
	if err != nil {
		t.Fatalf("retry ProcessUpload() error = %v", err)
	}
	if again.ID != got.ID {
		t.Fatalf("retry job ID = %q, want %q", again.ID, got.ID)
	}
	if jobs.created.ID != got.ID {
		t.Fatal("retry created another job")
	}
	if datasets.upload.JobID == nil || *datasets.upload.JobID != got.ID {
		t.Fatalf("metadata job ID = %v, want %q", datasets.upload.JobID, got.ID)
	}
}

func TestStageUploadRejectsEmptyFile(t *testing.T) {
	store := &submitObjectStore{objects: make(map[string][]byte)}
	svc := New(&submitDatasetRepo{}, &submitJobRepo{}, &submitBatchRepo{}, store, submitTxManager{})
	_, err := svc.StageUpload(context.Background(), "empty.jsonl", strings.NewReader(""))
	if !errors.Is(err, domainerrors.ErrInvalidInput) {
		t.Fatalf("StageUpload() error = %v, want invalid input", err)
	}
}

func TestProcessUploadRejectsInvalidID(t *testing.T) {
	svc := New(&submitDatasetRepo{}, &submitJobRepo{}, &submitBatchRepo{}, &submitObjectStore{}, submitTxManager{})
	_, err := svc.ProcessUpload(context.Background(), "not-a-uuid", job.ProcessingConfig{BatchSize: 1})
	if !errors.Is(err, domainerrors.ErrInvalidInput) {
		t.Fatalf("ProcessUpload() error = %v, want invalid input", err)
	}
}

type submitDatasetRepo struct {
	created *dataset.Dataset
	upload  *dataset.UploadMetadata
}

func (r *submitDatasetRepo) Create(_ context.Context, d *dataset.Dataset) error {
	copy := *d
	r.created = &copy
	return nil
}
func (*submitDatasetRepo) GetByID(context.Context, string) (*dataset.Dataset, error) {
	panic("not used")
}
func (r *submitDatasetRepo) CreateUpload(_ context.Context, upload *dataset.UploadMetadata) error {
	copy := *upload
	r.upload = &copy
	return nil
}
func (r *submitDatasetRepo) GetUpload(_ context.Context, id string) (*dataset.UploadMetadata, error) {
	if r.upload == nil || r.upload.ID != id {
		return nil, domainerrors.ErrNotFound
	}
	copy := *r.upload
	return &copy, nil
}
func (r *submitDatasetRepo) SetUploadJob(_ context.Context, uploadID, jobID string) error {
	if r.upload == nil || r.upload.ID != uploadID {
		return domainerrors.ErrNotFound
	}
	r.upload.JobID = &jobID
	return nil
}

type submitJobRepo struct {
	created       *job.Job
	updatedStatus job.Status
}

func (r *submitJobRepo) Create(_ context.Context, j *job.Job) error {
	copy := *j
	r.created = &copy
	return nil
}
func (r *submitJobRepo) GetByID(_ context.Context, id string) (*job.Job, error) {
	if r.created == nil || r.created.ID != id {
		return nil, domainerrors.ErrNotFound
	}
	copy := *r.created
	if r.updatedStatus != "" {
		copy.Status = r.updatedStatus
	}
	return &copy, nil
}
func (r *submitJobRepo) UpdateStatus(_ context.Context, _ string, status job.Status) error {
	r.updatedStatus = status
	return nil
}
func (*submitJobRepo) AddCounts(context.Context, string, job.Counts) error {
	panic("not used")
}
func (*submitJobRepo) FinaliseIfDone(context.Context, string) error { panic("not used") }

type submitBatchRepo struct {
	created []batch.Batch
}

func (r *submitBatchRepo) CreateMany(_ context.Context, created []batch.Batch) error {
	r.created = append([]batch.Batch(nil), created...)
	return nil
}
func (*submitBatchRepo) ClaimNext(context.Context, string, time.Duration) (*batch.Batch, error) {
	panic("not used")
}
func (*submitBatchRepo) Complete(context.Context, string, string, job.Counts) (bool, error) {
	panic("not used")
}
func (*submitBatchRepo) ListByJob(context.Context, string) ([]batch.Batch, error) {
	panic("not used")
}

type submitObjectStore struct {
	content  []byte
	putCalls int
	objects  map[string][]byte
}

func (s *submitObjectStore) Put(_ context.Context, key string, r io.Reader) error {
	s.putCalls++
	content, err := io.ReadAll(r)
	s.content = content
	if err == nil && s.objects != nil {
		s.objects[key] = append([]byte(nil), content...)
	}
	return err
}
func (s *submitObjectStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	content, ok := s.objects[key]
	if !ok {
		return nil, domainerrors.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(content)), nil
}
func (s *submitObjectStore) Exists(_ context.Context, key string) (bool, error) {
	_, ok := s.objects[key]
	return ok, nil
}
func (s *submitObjectStore) Delete(_ context.Context, key string) error {
	delete(s.objects, key)
	return nil
}

type submitTxManager struct{}

func (submitTxManager) WithinTx(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}
