package response

import (
	"errors"
	"net/http"
	"strings"

	"github.com/go-chi/render"
	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
)

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Error maps a domain error to an HTTP status. Services return domain errors;
// only this function knows about status codes.
func Error(w http.ResponseWriter, r *http.Request, err error) {
	if err == nil {
		err = errors.New("response.Error called with nil error")
	}

	status, code := http.StatusInternalServerError, "internal_error"
	msg := "something went wrong"

	switch {
	case isPayloadTooLarge(err):
		status, code, msg = http.StatusRequestEntityTooLarge, "payload_too_large", "upload exceeds the configured size limit"
	case errors.Is(err, domainerrors.ErrNotImplemented):
		status, code, msg = http.StatusNotImplemented, "not_implemented", "this endpoint is still a stub"
	case errors.Is(err, domainerrors.ErrNotFound):
		status, code, msg = http.StatusNotFound, "not_found", "resource not found"
	case errors.Is(err, domainerrors.ErrInvalidInput):
		status, code, msg = http.StatusBadRequest, "invalid_input", domainMessage(err, domainerrors.ErrInvalidInput)
	case errors.Is(err, domainerrors.ErrConflict):
		status, code, msg = http.StatusConflict, "conflict", domainMessage(err, domainerrors.ErrConflict)
	}

	logError(r, err, status, code)
	render.Status(r, status)
	render.JSON(w, r, errorBody{Error: errorDetail{Code: code, Message: msg}})
}

func logError(r *http.Request, err error, status int, code string) {
	event := zerolog.Ctx(r.Context()).With().
		Int("status", status).
		Str("error_code", code).
		Logger()
	if status >= http.StatusInternalServerError {
		event.Error().Err(err).Msg("request failed")
		return
	}
	event.Warn().Err(err).Msg("request rejected")
}

func domainMessage(err, sentinel error) string {
	message := strings.TrimSpace(strings.TrimPrefix(err.Error(), sentinel.Error()))
	message = strings.TrimLeft(message, ": ")
	if message == "" {
		return sentinel.Error()
	}
	return message
}

func isPayloadTooLarge(err error) bool {
	var maxBytesErr *http.MaxBytesError
	return errors.As(err, &maxBytesErr)
}
