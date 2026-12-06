// Package storage abstracts large-file storage. API and worker services use
// the same MinIO-backed implementation behind this interface.
package storage

import (
	"context"
	"io"
)

type ObjectStore interface {
	Put(ctx context.Context, key string, r io.Reader) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Exists(ctx context.Context, key string) (bool, error)
	Delete(ctx context.Context, key string) error
}
