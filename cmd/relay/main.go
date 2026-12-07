// Command relay publishes outbox rows to Redis Streams and runs the reconciler.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/bootstrap"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/outbox"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		slog.Error("relay exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	deps, err := bootstrap.Start(ctx, "relay")
	if err != nil {
		return err
	}
	defer deps.Close()
	cfg, log := deps.Config, deps.Log

	q := queue.New(deps.Redis)
	if err := q.EnsureGroups(ctx); err != nil {
		return err
	}

	// Queue depth and outbox lag are read when Prometheus scrapes. Only the
	// relay reports them: every process would see the same values.
	prometheus.MustRegister(telemetry.StateCollector{Depth: q.Len, Lag: deps.DB.OutboxLag, Log: log})
	if err := telemetry.ServeMetrics(ctx, cfg.RelayMetricsAddr, log); err != nil {
		return err
	}

	relay := outbox.NewRelay(deps.DB, q, log, cfg.RelayInterval)
	reconciler := outbox.NewReconciler(deps.DB, q, admission.New(deps.Redis), events.NewPublisher(deps.Redis), log, outbox.ReconcilerConfig{
		Interval:    cfg.ReconcileInterval,
		QueuedAfter: cfg.ReconcileQueuedAfter,
		LeaseAfter:  cfg.ReconcileLeaseAfter,
		LeaseTTL:    cfg.LeaseTTL,
	})

	// Both loops run until ctx is cancelled; wait for both before closing connections.
	log.Info("relay started", "interval", cfg.RelayInterval.String())
	var wg sync.WaitGroup
	wg.Go(func() { relay.Run(ctx) })      //nolint:errcheck // Run only returns nil
	wg.Go(func() { reconciler.Run(ctx) }) //nolint:errcheck
	wg.Wait()
	log.Info("relay stopped")
	return nil
}
