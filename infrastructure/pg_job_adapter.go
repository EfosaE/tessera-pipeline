package infrastructure

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/internal/db/sqlc"
)

// PgJobRepo implements job.Repository.
type PgJobRepo struct{ pool *pgxpool.Pool }

func NewPgJobRepo(pool *pgxpool.Pool) *PgJobRepo { return &PgJobRepo{pool: pool} }

func (r *PgJobRepo) Create(ctx context.Context, j *job.Job) error {
	id, err := parseUUID(j.ID)
	if err != nil {
		return fmt.Errorf("parse job ID: %w", err)
	}
	datasetID, err := parseUUID(j.DatasetID)
	if err != nil {
		return fmt.Errorf("parse dataset ID: %w", err)
	}
	config, err := json.Marshal(j.Config)
	if err != nil {
		return fmt.Errorf("encode job config: %w", err)
	}
	row, err := queriesFor(ctx, r.pool).CreateJob(ctx, sqlc.CreateJobParams{
		ID: id, DatasetID: datasetID, Status: string(j.Status), Config: config, InputCount: j.Counts.Input,
	})
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	created, err := toJob(row)
	if err != nil {
		return err
	}
	*j = *created
	return nil
}
func (r *PgJobRepo) GetByID(ctx context.Context, id string) (*job.Job, error) {
	jobID, err := parseUUID(id)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid job ID", domainerrors.ErrInvalidInput)
	}
	row, err := queriesFor(ctx, r.pool).GetJob(ctx, jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domainerrors.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	return toJob(row)
}
func (r *PgJobRepo) UpdateStatus(ctx context.Context, id string, s job.Status) error {
	jobID, err := parseUUID(id)
	if err != nil {
		return fmt.Errorf("%w: invalid job ID", domainerrors.ErrInvalidInput)
	}
	if err := queriesFor(ctx, r.pool).UpdateJobStatus(ctx, sqlc.UpdateJobStatusParams{ID: jobID, Status: string(s)}); err != nil {
		return fmt.Errorf("update job status: %w", err)
	}
	return nil
}
func (r *PgJobRepo) AddCounts(ctx context.Context, id string, d job.Counts) error {
	jobID, err := parseUUID(id)
	if err != nil {
		return fmt.Errorf("%w: invalid job ID", domainerrors.ErrInvalidInput)
	}
	if err := queriesFor(ctx, r.pool).AddJobCounts(ctx, sqlc.AddJobCountsParams{
		ID: jobID, AcceptedCount: d.Accepted, DuplicateCount: d.Duplicate,
		InvalidCount: d.Invalid, FilteredCount: d.Filtered,
	}); err != nil {
		return fmt.Errorf("add job counts: %w", err)
	}
	return nil
}

func (r *PgJobRepo) FinaliseIfDone(ctx context.Context, id string) error {
	jobID, err := parseUUID(id)
	if err != nil {
		return fmt.Errorf("parse job ID: %w", err)
	}
	if _, err := queriesFor(ctx, r.pool).FinaliseJobIfDone(ctx, jobID); err != nil {
		return fmt.Errorf("finalise job: %w", err)
	}
	return nil
}

func toJob(row sqlc.Job) (*job.Job, error) {
	var config job.ProcessingConfig
	if err := json.Unmarshal(row.Config, &config); err != nil {
		return nil, fmt.Errorf("decode job config: %w", err)
	}
	return &job.Job{
		ID: uuid.UUID(row.ID.Bytes).String(), DatasetID: uuid.UUID(row.DatasetID.Bytes).String(),
		Status: job.Status(row.Status), Config: config, Version: int(row.Version),
		Counts: job.Counts{Input: row.InputCount, Accepted: row.AcceptedCount,
			Duplicate: row.DuplicateCount, Invalid: row.InvalidCount, Filtered: row.FilteredCount},
		Error: row.Error, CreatedAt: row.CreatedAt.Time, UpdatedAt: row.UpdatedAt.Time,
	}, nil
}
