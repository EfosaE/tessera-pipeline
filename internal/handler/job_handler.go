package handler

import (
	"context"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/internal/response"
)

// JobReader is what the handler needs from the job service.
type JobReader interface {
	Get(ctx context.Context, id string) (*job.Job, error)
	Report(ctx context.Context, id string) (*job.Report, error)
	Output(ctx context.Context, id string) (io.ReadCloser, error)
}

type JobHandler struct{ svc JobReader }

func NewJobHandler(svc JobReader) *JobHandler { return &JobHandler{svc: svc} }

type statusResponse struct {
	JobID  string     `json:"job_id"`
	Status job.Status `json:"status"`
	Counts job.Counts `json:"counts"`
}

// Status handles GET /api/v1/jobs/{id}
func (h *JobHandler) Status(w http.ResponseWriter, r *http.Request) {
	j, err := h.svc.Get(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		response.Error(w, r, err)
		return
	}
	response.JSON(w, r, http.StatusOK, statusResponse{JobID: j.ID, Status: j.Status, Counts: j.Counts})
}

// Report handles GET /api/v1/jobs/{id}/report
func (h *JobHandler) Report(w http.ResponseWriter, r *http.Request) {
	rep, err := h.svc.Report(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		response.Error(w, r, err)
		return
	}
	response.JSON(w, r, http.StatusOK, rep)
}

// Download handles GET /api/v1/jobs/{id}/output (processed JSONL).
func (h *JobHandler) Download(w http.ResponseWriter, r *http.Request) {
	rc, err := h.svc.Output(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		response.Error(w, r, err)
		return
	}
	defer rc.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	_, _ = io.Copy(w, rc)
}
