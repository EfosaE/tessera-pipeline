// Package di wires concrete implementations to interfaces. It is the only
// place that knows which adapters are used.
package di

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"

	"github.com/EfosaE/tessera-pipeline/domain/job"
	"github.com/EfosaE/tessera-pipeline/infrastructure"
	"github.com/EfosaE/tessera-pipeline/internal/config"
	"github.com/EfosaE/tessera-pipeline/internal/db"
	"github.com/EfosaE/tessera-pipeline/internal/handler"
	"github.com/EfosaE/tessera-pipeline/internal/router"
	"github.com/EfosaE/tessera-pipeline/internal/worker"
	"github.com/EfosaE/tessera-pipeline/service/ingest"
	jobsvc "github.com/EfosaE/tessera-pipeline/service/job"
)

type API struct {
	Handler http.Handler
	Close   func()
}

func BuildAPI(ctx context.Context, cfg *config.Config, log zerolog.Logger) (*API, error) {
	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return nil, err
	}
	store, err := infrastructure.NewMinIOStore(ctx, cfg.MinioEndpoint, cfg.MinioAccessKey, cfg.MinioSecretKey, cfg.MinioBucket)
	if err != nil {
		pool.Close()
		return nil, err
	}

	datasets := infrastructure.NewPgDatasetRepo(pool)
	jobs := infrastructure.NewPgJobRepo(pool)
	batches := infrastructure.NewPgBatchRepo(pool)
	tx := infrastructure.NewPgTxManager(pool)

	ingestSvc := ingest.New(datasets, jobs, batches, store, tx)
	jobSvc := jobsvc.New(jobs, batches, store)

	defaultCfg := job.DefaultConfig()
	defaultCfg.BatchSize = cfg.DefaultBatchSize

	h := router.New(router.Deps{
		Health:   handler.NewHealthHandler(pool),
		Datasets: handler.NewDatasetHandler(ingestSvc, cfg.MaxUploadBytes, defaultCfg),
		Jobs:     handler.NewJobHandler(jobSvc),
		Log:      log,
	})
	return &API{Handler: h, Close: pool.Close}, nil
}

type Worker struct {
	Runner *worker.Runner
	Close  func()
}

func BuildWorker(ctx context.Context, cfg *config.Config, log zerolog.Logger) (*Worker, error) {
	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return nil, err
	}
	store, err := infrastructure.NewMinIOStore(ctx, cfg.MinioEndpoint, cfg.MinioAccessKey, cfg.MinioSecretKey, cfg.MinioBucket)
	if err != nil {
		pool.Close()
		return nil, err
	}

	return &Worker{
		Runner: &worker.Runner{
			WorkerID:     cfg.WorkerID,
			PollInterval: cfg.WorkerPollInterval,
			Lease:        cfg.LeaseDuration,
			Jobs:         infrastructure.NewPgJobRepo(pool),
			Datasets:     infrastructure.NewPgDatasetRepo(pool),
			Batches:      infrastructure.NewPgBatchRepo(pool),
			Dedup:        infrastructure.NewPgDedupRepo(pool),
			Store:        store,
			Tx:           infrastructure.NewPgTxManager(pool),
			Log:          log,
		},
		Close: pool.Close,
	}, nil
}
