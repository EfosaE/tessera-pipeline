package infrastructure

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/EfosaE/tessera-pipeline/domain/dataset"
	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/internal/db/sqlc"
)

// PgDatasetRepo implements dataset.Repository.
type PgDatasetRepo struct{ pool *pgxpool.Pool }

func NewPgDatasetRepo(pool *pgxpool.Pool) *PgDatasetRepo { return &PgDatasetRepo{pool: pool} }

func (r *PgDatasetRepo) Create(ctx context.Context, d *dataset.Dataset) error {
	id, err := parseUUID(d.ID)
	if err != nil {
		return fmt.Errorf("parse dataset ID: %w", err)
	}
	row, err := queriesFor(ctx, r.pool).CreateDataset(ctx, sqlc.CreateDatasetParams{
		ID: id, Name: d.Name, OriginalFilename: d.OriginalFilename,
		OriginalKey: d.OriginalKey, TotalDocuments: d.TotalDocuments,
	})
	if err != nil {
		return fmt.Errorf("create dataset: %w", err)
	}
	*d = toDataset(row)
	return nil
}
func (r *PgDatasetRepo) GetByID(ctx context.Context, id string) (*dataset.Dataset, error) {
	datasetID, err := parseUUID(id)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid dataset ID", domainerrors.ErrInvalidInput)
	}
	row, err := queriesFor(ctx, r.pool).GetDataset(ctx, datasetID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domainerrors.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get dataset: %w", err)
	}
	d := toDataset(row)
	return &d, nil
}

func (r *PgDatasetRepo) CreateUpload(ctx context.Context, upload *dataset.UploadMetadata) error {
	id, err := parseUUID(upload.ID)
	if err != nil {
		return fmt.Errorf("parse upload ID: %w", err)
	}
	row, err := queriesFor(ctx, r.pool).CreateUploadMetadata(ctx, sqlc.CreateUploadMetadataParams{
		ID:       id,
		Filename: upload.Filename,
		RawKey:   upload.RawKey,
	})
	if err != nil {
		return fmt.Errorf("create upload metadata: %w", err)
	}
	*upload = toUploadMetadata(row)
	return nil
}

func (r *PgDatasetRepo) GetUpload(ctx context.Context, id string) (*dataset.UploadMetadata, error) {
	uploadID, err := parseUUID(id)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid upload ID", domainerrors.ErrInvalidInput)
	}
	row, err := queriesFor(ctx, r.pool).GetUploadMetadata(ctx, uploadID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domainerrors.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get upload metadata: %w", err)
	}
	upload := toUploadMetadata(row)
	return &upload, nil
}

func (r *PgDatasetRepo) SetUploadJob(ctx context.Context, uploadID, jobID string) error {
	id, err := parseUUID(uploadID)
	if err != nil {
		return fmt.Errorf("%w: invalid upload ID", domainerrors.ErrInvalidInput)
	}
	jobUUID, err := parseUUID(jobID)
	if err != nil {
		return fmt.Errorf("%w: invalid job ID", domainerrors.ErrInvalidInput)
	}
	rows, err := queriesFor(ctx, r.pool).SetUploadJob(ctx, sqlc.SetUploadJobParams{
		ID:    id,
		JobID: jobUUID,
	})
	if err != nil {
		return fmt.Errorf("set upload job: %w", err)
	}
	if rows == 0 {
		upload, err := r.GetUpload(ctx, uploadID)
		if err != nil {
			return err
		}
		if upload.JobID != nil && *upload.JobID == jobID {
			return nil
		}
		return domainerrors.ErrConflict
	}
	return nil
}

func toDataset(row sqlc.Dataset) dataset.Dataset {
	return dataset.Dataset{
		ID: uuid.UUID(row.ID.Bytes).String(), Name: row.Name,
		OriginalFilename: row.OriginalFilename, OriginalKey: row.OriginalKey,
		TotalDocuments: row.TotalDocuments, CreatedAt: row.CreatedAt.Time,
	}
}

func parseUUID(id string) (pgtype.UUID, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return pgtype.UUID{}, err
	}
	var value pgtype.UUID
	copy(value.Bytes[:], parsed[:])
	value.Valid = true
	return value, nil
}

func toUploadMetadata(row sqlc.UploadMetadatum) dataset.UploadMetadata {
	upload := dataset.UploadMetadata{
		ID:        uuid.UUID(row.ID.Bytes).String(),
		Filename:  row.Filename,
		RawKey:    row.RawKey,
		CreatedAt: row.CreatedAt.Time,
		UpdatedAt: row.UpdatedAt.Time,
	}
	if row.JobID.Valid {
		jobID := uuid.UUID(row.JobID.Bytes).String()
		upload.JobID = &jobID
	}
	return upload
}
