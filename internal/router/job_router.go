package router

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"

	"github.com/EfosaE/tessera-pipeline/internal/handler"
)

func jobRoutes(h *handler.JobHandler) http.Handler {
	r := chi.NewRouter()
	r.Use(chimw.Timeout(defaultTimeout))
	r.Get("/{id}", h.Status)          // GET /api/v1/jobs/{id}
	r.Get("/{id}/report", h.Report)   // GET /api/v1/jobs/{id}/report
	r.Get("/{id}/output", h.Download) // GET /api/v1/jobs/{id}/output
	return r
}
