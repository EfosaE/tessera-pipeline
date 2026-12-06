package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/internal/handler"
	"github.com/EfosaE/tessera-pipeline/service/ingest"
)

func TestUploadStagesFileWithoutSubmittingIt(t *testing.T) {
	svc := &fakeDatasetService{}
	h := handler.NewDatasetHandler(svc, 1<<20, job.DefaultConfig())

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", "reviews.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, "{\"id\":1}\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/uploads", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	rec := httptest.NewRecorder()
	h.Upload(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusCreated, rec.Body.String())
	}
	var got struct {
		UploadID string `json:"upload_id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.UploadID != "staged-id" || got.Filename != "reviews.jsonl" {
		t.Fatalf("response = %+v", got)
	}
	if svc.stageCalls != 1 || svc.processCalls != 0 || svc.submitCalls != 0 {
		t.Fatalf("calls: stage=%d process=%d submit=%d", svc.stageCalls, svc.processCalls, svc.submitCalls)
	}
}

func TestUploadEnforcesConfiguredSizeLimit(t *testing.T) {
	svc := &fakeDatasetService{}
	h := handler.NewDatasetHandler(svc, 8, job.DefaultConfig())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/uploads", bytes.NewBufferString("multipart body larger than limit"))
	req.Header.Set("Content-Type", "multipart/form-data; boundary=not-used")
	rec := httptest.NewRecorder()

	h.Upload(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusRequestEntityTooLarge, rec.Body.String())
	}
	if svc.stageCalls != 0 {
		t.Fatal("oversized request reached staging service")
	}
}

func TestProcessStartsStagedUpload(t *testing.T) {
	svc := &fakeDatasetService{}
	h := handler.NewDatasetHandler(svc, 1<<20, job.DefaultConfig())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/uploads/staged-id/process", nil)
	routeCtx := chi.NewRouteContext()
	routeCtx.URLParams.Add("id", "staged-id")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))
	rec := httptest.NewRecorder()

	h.Process(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusAccepted, rec.Body.String())
	}
	if svc.processCalls != 1 || svc.submitCalls != 0 {
		t.Fatalf("calls: process=%d submit=%d", svc.processCalls, svc.submitCalls)
	}
}

func TestCreateReadsConfigFieldsAfterFile(t *testing.T) {
	svc := &fakeDatasetService{}
	defaults := job.ProcessingConfig{MinLength: 10, BatchSize: 1000, NormaliseWhitespace: true}
	h := handler.NewDatasetHandler(svc, 1<<20, defaults)

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", "reviews.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, "{\"id\":\"a\",\"text\":\"a useful review\"}\n"); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"min_length": "5", "max_length": "100", "batch_size": "2",
	} {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/datasets", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	rec := httptest.NewRecorder()
	h.Create(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusAccepted, rec.Body.String())
	}
	want := job.ProcessingConfig{MinLength: 5, MaxLength: 100, BatchSize: 2, NormaliseWhitespace: true}
	if svc.lastConfig != want {
		t.Fatalf("config = %+v, want %+v", svc.lastConfig, want)
	}
	if svc.submitCalls != 1 {
		t.Fatalf("submit calls = %d, want 1", svc.submitCalls)
	}
}

func TestCreateRejectsInvalidConfigBeforeSubmit(t *testing.T) {
	svc := &fakeDatasetService{}
	h := handler.NewDatasetHandler(svc, 1<<20, job.DefaultConfig())

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", "reviews.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(part, "{\"id\":\"a\",\"text\":\"a useful review\"}\n")
	if err := writer.WriteField("batch_size", "0"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/api/v1/datasets", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	rec := httptest.NewRecorder()
	h.Create(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	if svc.submitCalls != 0 {
		t.Fatal("invalid config reached submit service")
	}
}

type fakeDatasetService struct {
	stageCalls   int
	processCalls int
	submitCalls  int
	lastConfig   job.ProcessingConfig
}

func (s *fakeDatasetService) StageUpload(_ context.Context, filename string, r io.Reader) (*ingest.StagedUpload, error) {
	s.stageCalls++
	if _, err := io.Copy(io.Discard, r); err != nil {
		return nil, err
	}
	return &ingest.StagedUpload{ID: "staged-id", Filename: filename}, nil
}

func (s *fakeDatasetService) ProcessUpload(context.Context, string, job.ProcessingConfig) (*job.Job, error) {
	s.processCalls++
	return &job.Job{ID: "job-id", Status: job.StatusQueued}, nil
}

func (s *fakeDatasetService) Submit(_ context.Context, _ string, r io.Reader, cfg job.ProcessingConfig) (*job.Job, error) {
	s.submitCalls++
	s.lastConfig = cfg
	_, _ = io.Copy(io.Discard, r)
	return &job.Job{ID: "job-id", Status: job.StatusQueued}, nil
}
