package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/EfosaE/tessera-pipeline/internal/response"
)

// Pinger is satisfied by *pgxpool.Pool. Defined here (consumer side) so the
// handler can be tested with a tiny fake.
type Pinger interface {
	Ping(ctx context.Context) error
}

type HealthHandler struct{ db Pinger }

func NewHealthHandler(db Pinger) *HealthHandler { return &HealthHandler{db: db} }

// Live: the process is up. Never touches dependencies.
func (h *HealthHandler) Live(w http.ResponseWriter, r *http.Request) {
	response.JSON(w, r, http.StatusOK, map[string]string{"status": "ok"})
}

// Ready: dependencies are reachable. Extend with the object store later.
func (h *HealthHandler) Ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.db.Ping(ctx); err != nil {
		response.JSON(w, r, http.StatusServiceUnavailable, map[string]string{"status": "database unavailable"})
		return
	}
	response.JSON(w, r, http.StatusOK, map[string]string{"status": "ready"})
}
