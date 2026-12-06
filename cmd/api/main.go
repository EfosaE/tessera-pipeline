package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/EfosaE/tessera-pipeline/di"
	"github.com/EfosaE/tessera-pipeline/internal/config"
	"github.com/EfosaE/tessera-pipeline/internal/logger"
	"github.com/EfosaE/tessera-pipeline/internal/server"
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

	api, err := di.BuildAPI(ctx, cfg, log)
	if err != nil {
		log.Fatal().Err(err).Msg("build api")
	}
	defer api.Close()

	if err := server.New(":"+cfg.HTTPPort, api.Handler, log).Run(ctx); err != nil {
		log.Fatal().Err(err).Msg("server stopped")
	}
}
