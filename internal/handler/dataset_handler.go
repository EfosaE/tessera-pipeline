package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/internal/response"
	"github.com/EfosaE/tessera-pipeline/service/ingest"
)

// DatasetSubmitter is what the handler needs from the ingest service.
type DatasetSubmitter interface {
	Submit(ctx context.Context, filename string, r io.Reader, cfg job.ProcessingConfig) (*job.Job, error)
}

type DatasetUploader interface {
	StageUpload(ctx context.Context, filename string, r io.Reader) (*ingest.StagedUpload, error)
	ProcessUpload(ctx context.Context, id string, cfg job.ProcessingConfig) (*job.Job, error)
}

type DatasetService interface {
	DatasetSubmitter
	DatasetUploader
}

type DatasetHandler struct {
	svc            DatasetService
	maxUploadBytes int64
	defaultCfg     job.ProcessingConfig
}

func NewDatasetHandler(svc DatasetService, maxUploadBytes int64, defaultCfg job.ProcessingConfig) *DatasetHandler {
	return &DatasetHandler{svc: svc, maxUploadBytes: maxUploadBytes, defaultCfg: defaultCfg}
}

type submitResponse struct {
	JobID          string     `json:"job_id"`
	Status         job.Status `json:"status"`
	TotalDocuments int64      `json:"total_documents"`
}

type uploadResponse struct {
	UploadID string `json:"upload_id"`
	Filename string `json:"filename"`
}

// Upload stages POST /api/v1/uploads without creating a job.
func (h *DatasetHandler) Upload(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxUploadBytes)
	mr, err := r.MultipartReader()
	if err != nil {
		response.Error(w, r, fmt.Errorf("%w: expected multipart/form-data", domainerrors.ErrInvalidInput))
		return
	}
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			response.Error(w, r, fmt.Errorf("%w: missing \"file\" field", domainerrors.ErrInvalidInput))
			return
		}
		if err != nil {
			response.Error(w, r, fmt.Errorf("%w: %w", domainerrors.ErrInvalidInput, err))
			return
		}
		if part.FormName() != "file" {
			continue
		}
		filename := part.FileName()
		if filename == "" {
			response.Error(w, r, fmt.Errorf("%w: file name is required", domainerrors.ErrInvalidInput))
			return
		}
		upload, err := h.svc.StageUpload(r.Context(), filename, part)
		if err != nil {
			response.Error(w, r, err)
			return
		}
		response.JSON(w, r, http.StatusCreated, uploadResponse{UploadID: upload.ID, Filename: upload.Filename})
		return
	}
}

// Process starts core ingestion for a staged upload.
func (h *DatasetHandler) Process(w http.ResponseWriter, r *http.Request) {
	j, err := h.svc.ProcessUpload(r.Context(), chi.URLParam(r, "id"), h.defaultCfg)
	if err != nil {
		response.Error(w, r, err)
		return
	}
	response.JSON(w, r, http.StatusAccepted, submitResponse{
		JobID: j.ID, Status: j.Status, TotalDocuments: j.Counts.Input,
	})
}

// Create handles POST /api/v1/datasets (multipart/form-data, field "file").
// Multipart parsing keeps large file parts on disk; the service receives the
// file as a stream rather than loading it into memory.
func (h *DatasetHandler) Create(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, h.maxUploadBytes)
	if err := r.ParseMultipartForm(1 << 20); err != nil {
		response.Error(w, r, fmt.Errorf("%w: expected a valid multipart/form-data request: %w", domainerrors.ErrInvalidInput, err))
		return
	}
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}
	cfg, err := processingConfig(r, h.defaultCfg)
	if err != nil {
		response.Error(w, r, err)
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		response.Error(w, r, fmt.Errorf("%w: missing \"file\" field", domainerrors.ErrInvalidInput))
		return
	}
	defer file.Close()

	j, err := h.svc.Submit(r.Context(), header.Filename, file, cfg)
	if err != nil {
		response.Error(w, r, err)
		return
	}
	response.JSON(w, r, http.StatusAccepted, submitResponse{
		JobID: j.ID, Status: j.Status, TotalDocuments: j.Counts.Input,
	})
}

func processingConfig(r *http.Request, defaults job.ProcessingConfig) (job.ProcessingConfig, error) {
	cfg := defaults
	for _, field := range []struct {
		name  string
		value *int
	}{
		{name: "min_length", value: &cfg.MinLength},
		{name: "max_length", value: &cfg.MaxLength},
		{name: "batch_size", value: &cfg.BatchSize},
	} {
		text := r.FormValue(field.name)
		if text == "" {
			continue
		}
		parsed, err := strconv.Atoi(text)
		if err != nil || parsed < 0 {
			return job.ProcessingConfig{}, fmt.Errorf("%w: %s must be a non-negative integer", domainerrors.ErrInvalidInput, field.name)
		}
		*field.value = parsed
	}
	if cfg.BatchSize == 0 {
		return job.ProcessingConfig{}, fmt.Errorf("%w: batch_size must be positive", domainerrors.ErrInvalidInput)
	}
	if cfg.MaxLength > 0 && cfg.MinLength > cfg.MaxLength {
		return job.ProcessingConfig{}, fmt.Errorf("%w: min_length cannot exceed max_length", domainerrors.ErrInvalidInput)
	}
	return cfg, nil
}
