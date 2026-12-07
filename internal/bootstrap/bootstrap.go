// Package bootstrap is the startup sequence shared by every binary: load
// .env and config, set up logging, and connect to Postgres and Redis.
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/config"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

// Deps are the connections every binary needs.
type Deps struct {
	Config config.Config
	Log    *slog.Logger
	DB     *store.Store
	Redis  *redis.Client

	stopTracing func(context.Context) error
}

// Close flushes the last spans and releases the connections. Safe to defer
// right after Start succeeds.
func (d *Deps) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.stopTracing(ctx); err != nil {
		d.Log.Warn("flush traces", "err", err)
	}
	d.Redis.Close()
	d.DB.Close()
}

// Start loads configuration and connects to Postgres and Redis. service names
// the binary in every log line ("api", "relay", "worker").
func Start(ctx context.Context, service string) (*Deps, error) {
	// Load .env for local development. A missing file is fine: in production
	// the variables come from the real environment. Existing variables win.
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("load .env: %w", err)
	}

	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}

	log := telemetry.NewLogger(cfg.LogLevel).With("service", service)
	slog.SetDefault(log)
	redis.SetLogger(telemetry.RedisLogger{Log: log})

	if cfg.PprofAddr != "" { // until the process's ctx ends
		if err := telemetry.ServePprof(ctx, cfg.PprofAddr, log); err != nil {
			return nil, err
		}
	}

	// Give startup connections a deadline so a dead database fails fast
	// instead of hanging forever.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	db, err := store.New(ctx, cfg.DatabaseURL, cfg.DBSchema)
	if err != nil {
		return nil, err
	}

	rdb, err := ConnectRedis(ctx, cfg.RedisURL)
	if err != nil {
		db.Close()
		return nil, err
	}

	stopTracing, err := telemetry.InitTracing(ctx, cfg.OTelServiceName+"-"+service, cfg.OTelEndpoint)
	if err != nil {
		rdb.Close()
		db.Close()
		return nil, err
	}
	if cfg.OTelEndpoint != "" {
		log.Info("tracing on", "endpoint", cfg.OTelEndpoint)
	}

	return &Deps{Config: cfg, Log: log, DB: db, Redis: rdb, stopTracing: stopTracing}, nil
}

// ConnectRedis parses a redis:// or rediss:// URL and checks the server answers.
func ConnectRedis(ctx context.Context, url string) (*redis.Client, error) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	rdb := redis.NewClient(opts)
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return rdb, nil
}
