package router

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/internal/handler"
	"github.com/EfosaE/tessera-pipeline/internal/middleware"
)

// Deps are the handlers the router needs. Built in di/builders.go.
type Deps struct {
	Health   *handler.HealthHandler
	Datasets *handler.DatasetHandler
	Jobs     *handler.JobHandler
	Log      zerolog.Logger
}

func New(d Deps) http.Handler {
	r := chi.NewRouter()
	r.Use(chimw.RequestID, chimw.RealIP, chimw.Recoverer)
	r.Use(middleware.RequestLogger(d.Log))

	r.Get("/healthz", d.Health.Live)
	r.Get("/readyz", d.Health.Ready)

	r.Route("/api/v1", func(api chi.Router) {
		// Per-route timeouts, not a global one: uploads of big files must not
		// be cut off at 30s.
		api.Mount("/uploads", uploadRoutes(d.Datasets))
		api.Mount("/datasets", datasetRoutes(d.Datasets))
		api.Mount("/jobs", jobRoutes(d.Jobs))
	})
	return r
}

// defaultTimeout is applied to the cheap read endpoints only.
const defaultTimeout = 15 * time.Second
