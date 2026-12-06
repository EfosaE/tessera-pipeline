package middleware

import "net/http"

// Backpressure is a PLACEHOLDER for Milestone 6 (see credora's backpressure.go).
// Idea: when too many batches are PENDING (or Kafka consumer lag is high),
// reject new uploads with 429 + Retry-After instead of accepting work the
// platform cannot finish. For now it passes everything through.
func Backpressure(next http.Handler) http.Handler {
	return next
}
