// Command api runs the genqueue HTTP API.
package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/api"
	"github.com/hash1khn/genqueue/internal/auth"
	"github.com/hash1khn/genqueue/internal/config"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

// tenantCacheTTL is how long a resolved API key is trusted before Postgres is
// asked again. A revoked key keeps working for at most this long.
const tenantCacheTTL = 60 * time.Second

func main() {
	if err := run(); err != nil {
		slog.Error("api exited", "err", err)
		os.Exit(1)
	}
}

// run holds the real program. Returning an error (instead of calling os.Exit
// deep inside) means every defer below runs, so connections close cleanly.
func run() error {
	// Load .env for local development. A missing file is fine: in production
	// the variables come from the real environment. Existing variables win.
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("load .env: %w", err)
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := telemetry.NewLogger(cfg.LogLevel)
	slog.SetDefault(logger)
	redis.SetLogger(telemetry.RedisLogger{Log: logger})

	// ctx is cancelled on Ctrl-C (SIGINT) or SIGTERM (what Docker/Kubernetes send).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Give startup connections a deadline so a dead database fails fast
	// instead of hanging forever.
	startCtx, startCancel := context.WithTimeout(ctx, 10*time.Second)
	defer startCancel()

	db, err := store.New(startCtx, cfg.DatabaseURL, cfg.DBSchema)
	if err != nil {
		return err
	}
	defer db.Close()

	redisOpts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return fmt.Errorf("parse redis url: %w", err)
	}
	rdb := redis.NewClient(redisOpts)
	defer rdb.Close()
	if err := rdb.Ping(startCtx).Err(); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewRouter(api.Deps{
			Logger: logger,
			Checks: map[string]api.Check{
				"postgres": db.Ping, // a method value: db.Ping already matches func(context.Context) error
				"redis":    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
			},
			Auth:        auth.New(db.TenantByKeyHash, tenantCacheTTL),
			Generations: db, // *store.Store satisfies api.GenerationStore
		}),
		ReadHeaderTimeout: 5 * time.Second, // stops clients that open connections and send headers slowly
		IdleTimeout:       60 * time.Second,
		// No WriteTimeout on purpose: SSE responses (/events) stay open for minutes.
	}

	// ListenAndServe blocks, so run it in a goroutine and wait for either a
	// server error or a shutdown signal.
	serverErr := make(chan error, 1)
	go func() {
		logger.Info("api listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	select {
	case err := <-serverErr:
		return fmt.Errorf("http server: %w", err) // e.g. port already in use
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	// Stop accepting new connections and wait for in-flight requests to finish,
	// up to ShutdownTimeout. A fresh context, because ctx is already cancelled.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	logger.Info("api stopped")
	return nil
}
