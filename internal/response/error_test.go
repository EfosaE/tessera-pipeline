package response_test

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/internal/response"
)

func TestErrorLogsWrappedContextWithoutExposingInternalError(t *testing.T) {
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/id", nil)
	req = req.WithContext(log.WithContext(req.Context()))
	rec := httptest.NewRecorder()
	err := errors.New("load job from postgres: connection refused")

	response.Error(rec, req, err)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if strings.Contains(rec.Body.String(), "connection refused") {
		t.Fatalf("internal error leaked in response: %s", rec.Body.String())
	}
	if !strings.Contains(logs.String(), "load job from postgres: connection refused") {
		t.Fatalf("wrapped error context missing from logs: %s", logs.String())
	}
}

func TestErrorReturnsSpecificInvalidInputContext(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/uploads", nil)
	rec := httptest.NewRecorder()

	response.Error(rec, req, fmt.Errorf("%w: filename is required", domainerrors.ErrInvalidInput))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if !strings.Contains(rec.Body.String(), "filename is required") {
		t.Fatalf("invalid input context missing from response: %s", rec.Body.String())
	}
}

func TestErrorHandlesPayloadLimitBeforeInvalidInput(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/uploads", nil)
	rec := httptest.NewRecorder()
	err := errors.Join(domainerrors.ErrInvalidInput, &http.MaxBytesError{Limit: 10})

	response.Error(rec, req, err)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
}
