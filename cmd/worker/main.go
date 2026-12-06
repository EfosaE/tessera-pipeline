package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/EfosaE/tessera-pipeline/di"
	"github.com/EfosaE/tessera-pipeline/internal/config"
	"github.com/EfosaE/tessera-pipeline/internal/logger"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		println("config error:", err.Error())
		os.Exit(1)
	}
	log := logger.New(cfg.Env, cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	w, err := di.BuildWorker(ctx, cfg, log)
	if err != nil {
		log.Fatal().Err(err).Msg("build worker")
	}
	defer w.Close()

	if err := w.Runner.Run(ctx); err != nil {
		log.Fatal().Err(err).Msg("worker stopped")
	}
}
