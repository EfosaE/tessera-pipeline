package config

import (
	"fmt"
	"os"
	"time"

	"github.com/joho/godotenv"
	"github.com/spf13/viper"
)

type Config struct {
	Env      string
	LogLevel string

	HTTPPort       string
	MaxUploadBytes int64

	DatabaseURL string

	MinioEndpoint  string
	MinioAccessKey string
	MinioSecretKey string
	MinioBucket    string

	DefaultBatchSize   int
	WorkerID           string
	WorkerPollInterval time.Duration
	LeaseDuration      time.Duration

	// TODO(M3): KafkaBrokers, KafkaTopicBatches, KafkaTopicResults, KafkaGroupID
}

// Load reads .env (if present) and then environment variables.
func Load() (*Config, error) {
	_ = godotenv.Load() // fine if there is no .env (e.g. in Docker)

	v := viper.New()
	v.AutomaticEnv()

	v.SetDefault("APP_ENV", "development")
	v.SetDefault("LOG_LEVEL", "debug")
	v.SetDefault("HTTP_PORT", "8080")
	v.SetDefault("MAX_UPLOAD_MB", 256)
	v.SetDefault("DEFAULT_BATCH_SIZE", 1000)
	v.SetDefault("WORKER_POLL_INTERVAL", "2s")
	v.SetDefault("LEASE_DURATION", "60s")

	host, _ := os.Hostname()
	v.SetDefault("WORKER_ID", host)

	cfg := &Config{
		Env:                v.GetString("APP_ENV"),
		LogLevel:           v.GetString("LOG_LEVEL"),
		HTTPPort:           v.GetString("HTTP_PORT"),
		MaxUploadBytes:     v.GetInt64("MAX_UPLOAD_MB") << 20,
		DatabaseURL:        v.GetString("DATABASE_URL"),
		MinioEndpoint:      v.GetString("MINIO_ENDPOINT"),
		MinioAccessKey:     v.GetString("MINIO_ACCESS_KEY"),
		MinioSecretKey:     v.GetString("MINIO_SECRET_KEY"),
		MinioBucket:        v.GetString("MINIO_BUCKET"),
		DefaultBatchSize:   v.GetInt("DEFAULT_BATCH_SIZE"),
		WorkerID:           v.GetString("WORKER_ID"),
		WorkerPollInterval: v.GetDuration("WORKER_POLL_INTERVAL"),
		LeaseDuration:      v.GetDuration("LEASE_DURATION"),
	}

	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required (see .env.example)")
	}
	if cfg.MinioEndpoint == "" || cfg.MinioAccessKey == "" || cfg.MinioSecretKey == "" || cfg.MinioBucket == "" {
		return nil, fmt.Errorf("MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, and MINIO_BUCKET are required (see .env.example)")
	}
	return cfg, nil
}
