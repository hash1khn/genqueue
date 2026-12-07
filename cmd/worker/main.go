// Command worker runs a pool of workers that execute generation jobs.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/bootstrap"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/storage"
	"github.com/hash1khn/genqueue/internal/telemetry"
	"github.com/hash1khn/genqueue/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	deps, err := bootstrap.Start(ctx, "worker")
	if err != nil {
		return err
	}
	defer deps.Close()
	cfg := deps.Config

	q := queue.New(deps.Redis)
	if err := q.EnsureGroups(ctx); err != nil {
		return err
	}

	outputs, err := storage.New(storage.Config{
		Endpoint: cfg.S3Endpoint, Region: cfg.S3Region, Bucket: cfg.S3Bucket,
		AccessKeyID: cfg.S3AccessKeyID, SecretAccessKey: cfg.S3SecretAccessKey,
	})
	if err != nil {
		return err
	}
	bucketCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := outputs.EnsureBucket(bucketCtx); err != nil {
		return err
	}

	// Each process needs a unique consumer name. A random one is fine: a
	// restarted worker's old pending messages are recovered by XAUTOCLAIM.
	id := cfg.WorkerID
	if id == "" {
		id = "worker-" + uuid.NewString()[:8]
	}

	if err := telemetry.ServeMetrics(ctx, cfg.WorkerMetricsAddr, deps.Log); err != nil {
		return err
	}

	pool := worker.New(worker.Config{
		ID:                id,
		Concurrency:       cfg.Workers,
		Block:             time.Duration(cfg.WorkerBlockMS) * time.Millisecond,
		LeaseTTL:          cfg.LeaseTTL,
		AutoclaimInterval: cfg.AutoclaimInterval,
		AutoclaimMinIdle:  cfg.AutoclaimMinIdle,
		ShutdownGrace:     cfg.ShutdownGrace,
	}, worker.Deps{
		DB:        deps.DB,
		Queue:     q,
		Provider:  provider.NewMock(cfg.MockLatencyScale, cfg.MockFailureScale),
		Outputs:   outputs,
		Admission: admission.New(deps.Redis),
		Events:    events.NewPublisher(deps.Redis),
		Log:       deps.Log,
	})

	return pool.Run(ctx)
}
