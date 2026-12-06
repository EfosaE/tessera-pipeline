// Package dataset models an uploaded dataset and its preserved original.
package dataset

import (
	"context"
	"time"
)

type Dataset struct {
	ID               string
	Name             string
	OriginalFilename string
	OriginalKey      string // object-store key of the untouched upload
	TotalDocuments   int64
	CreatedAt        time.Time
}

type UploadMetadata struct {
	ID        string
	Filename  string
	RawKey    string
	JobID     *string
	CreatedAt time.Time
	UpdatedAt time.Time
}

type Repository interface {
	Create(ctx context.Context, d *Dataset) error
	GetByID(ctx context.Context, id string) (*Dataset, error)
	CreateUpload(ctx context.Context, upload *UploadMetadata) error
	GetUpload(ctx context.Context, id string) (*UploadMetadata, error)
	SetUploadJob(ctx context.Context, uploadID, jobID string) error
}
