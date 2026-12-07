// Command api runs the genqueue HTTP API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/api"
	"github.com/hash1khn/genqueue/internal/auth"
	"github.com/hash1khn/genqueue/internal/bootstrap"
	"github.com/hash1khn/genqueue/internal/dlq"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/ratelimit"
	"github.com/hash1khn/genqueue/internal/storage"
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
	// ctx is cancelled on Ctrl-C (SIGINT) or SIGTERM (what Docker/Kubernetes send).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	deps, err := bootstrap.Start(ctx, "api")
	if err != nil {
		return err
	}
	defer deps.Close()
	cfg, logger, db, rdb := deps.Config, deps.Log, deps.DB, deps.Redis

	outputs, err := storage.New(storage.Config{
		Endpoint: cfg.S3Endpoint, Region: cfg.S3Region, Bucket: cfg.S3Bucket,
		AccessKeyID: cfg.S3AccessKeyID, SecretAccessKey: cfg.S3SecretAccessKey,
	})
	if err != nil {
		return err
	}

	if cfg.AdminAPIKey == "" {
		logger.Info("ADMIN_API_KEY not set: the /admin endpoints are off")
	}
	q, adm := queue.New(rdb), admission.New(rdb)

	// srv.Shutdown waits for every open request to finish, and an SSE stream
	// never finishes by itself. Closing this channel when shutdown begins ends
	// the streams, so their clients reconnect to another instance.
	stopStreams := make(chan struct{})

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: api.NewRouter(api.Deps{
			Logger: logger,
			Checks: map[string]api.Check{
				"postgres": db.Ping, // a method value: db.Ping already matches func(context.Context) error
				"redis":    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
			},
			Auth:         auth.New(db.TenantByKeyHash, tenantCacheTTL),
			Generations:  db, // *store.Store satisfies api.GenerationStore
			Outputs:      outputs,
			OutputURLTTL: cfg.OutputURLTTL,
			Cancels:      q, // DELETE signals running workers through gen:cancel
			Events:       events.NewPublisher(rdb),
			Subscriber:   events.NewSubscriber(rdb),
			Shutdown:     stopStreams,
			RateLimiter:  ratelimit.New(rdb),
			Admission:    adm,
			MaxBacklog:   map[string]int64{"high": cfg.QueueMaxBacklogHigh, "low": cfg.QueueMaxBacklogLow},
			LeaseTTL:     cfg.LeaseTTL,
			AdminKey:     cfg.AdminAPIKey,
			DLQ:          dlq.New(db, q, adm, logger),
		}),
		ReadHeaderTimeout: 5 * time.Second, // stops clients that open connections and send headers slowly
		IdleTimeout:       60 * time.Second,
		// No WriteTimeout on purpose: SSE responses (/events) stay open for minutes.
	}
	srv.RegisterOnShutdown(func() { close(stopStreams) })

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
