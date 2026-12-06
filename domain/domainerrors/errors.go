// Package domainerrors holds sentinel errors shared across layers.
// Handlers map these to HTTP status codes (see internal/response/error.go),
// so services never need to know about HTTP.
package domainerrors

import "errors"

var (
	ErrNotImplemented = errors.New("not implemented")
	ErrNotFound       = errors.New("not found")
	ErrInvalidInput   = errors.New("invalid input")
	ErrConflict       = errors.New("conflict")
	// ErrNoWork is returned by batch.Repository.ClaimNext when nothing is claimable.
	// It is a normal condition for a polling worker, not a failure.
	ErrNoWork = errors.New("no work available")
)
