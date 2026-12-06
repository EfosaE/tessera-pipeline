package router

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/EfosaE/tessera-pipeline/internal/handler"
	"github.com/EfosaE/tessera-pipeline/internal/middleware"
)

func datasetRoutes(h *handler.DatasetHandler) http.Handler {
	r := chi.NewRouter()
	r.With(middleware.Backpressure).Post("/", h.Create) // POST /api/v1/datasets
	// TODO(M5): GET /{id}/versions, GET /{id}/versions/{n}
	return r
}

func uploadRoutes(h *handler.DatasetHandler) http.Handler {
	r := chi.NewRouter()
	r.Post("/", h.Upload) // POST /api/v1/uploads
	r.With(middleware.Backpressure).Post("/{id}/process", h.Process)
	return r
}
