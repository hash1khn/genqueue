package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// lockKey identifies the reconciler's Postgres advisory lock. Any constant
// works as long as nothing else uses it; this is "genq" in ASCII.
const lockKey int64 = 0x67656e71

// ReconcilerConfig holds the reconciler's timings.
type ReconcilerConfig struct {
	Interval time.Duration
	// QueuedAfter: a queued job with no outbox row that has waited this long
	// probably lost its stream message. Must exceed the worst normal queue wait,
	// or jobs that are just waiting get duplicated.
	QueuedAfter time.Duration
	// LeaseAfter: a running job whose lease expired this long ago and that no
	// worker reclaimed has lost its stream message too.
	LeaseAfter time.Duration
	LeaseTTL   time.Duration
}

// Reconciler repairs state that Redis lost. Postgres is the source of truth,
// so anything missing from Redis can be rebuilt from it.
type Reconciler struct {
	db    *store.Store
	q     *queue.Queue
	log   *slog.Logger
	cfg   ReconcilerConfig
	runID string // last seen Redis run_id; a change means Redis restarted
}

func NewReconciler(db *store.Store, q *queue.Queue, log *slog.Logger, cfg ReconcilerConfig) *Reconciler {
	return &Reconciler{db: db, q: q, log: log.With("component", "reconciler"), cfg: cfg}
}

// Run reconciles once at startup and then every Interval until ctx is cancelled.
func (r *Reconciler) Run(ctx context.Context) error {
	t := time.NewTicker(r.cfg.Interval)
	defer t.Stop()
	for {
		ran, err := r.db.WithAdvisoryLock(ctx, lockKey, r.reconcile)
		switch {
		case err != nil && ctx.Err() == nil:
			r.log.Error("reconcile failed", "err", err)
		case !ran:
			r.log.Debug("another relay holds the reconcile lock; skipping")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

func (r *Reconciler) reconcile(ctx context.Context) error {
	// 1. Lost messages. Normally only jobs queued longer than QueuedAfter; after a
	//    Redis restart, every queued job right away (duplicates are harmless).
	threshold := r.cfg.QueuedAfter
	runID, err := r.q.RunID(ctx)
	if err != nil {
		r.log.Warn("read redis run_id", "err", err)
	} else if r.runID != "" && runID != r.runID {
		r.log.Warn("redis restarted; re-enqueueing every queued job", "old_run_id", r.runID, "new_run_id", runID)
		threshold = 0
	}

	n, err := r.db.RequeueStaleQueued(ctx, threshold)
	if err != nil {
		return err
	}
	if n > 0 {
		r.log.Warn("re-enqueued queued jobs with lost messages", "count", n)
	}
	if runID != "" {
		r.runID = runID // only after the re-enqueue succeeded, so a failure is retried next cycle
	}

	// 2. Abandoned leases: running jobs that nobody will ever reclaim.
	recovered, err := r.db.RecoverAbandoned(ctx, r.cfg.LeaseAfter, r.cfg.LeaseTTL)
	if err != nil {
		return err
	}
	for _, j := range recovered {
		r.log.Warn("recovered abandoned job", "generation_id", j.ID, "status", j.Status)
		if j.Status == store.StatusFailed {
			if err := r.q.DeadLetter(ctx, j.ID, "lease_lost", j.LastError); err != nil {
				r.log.Error("dead-letter failed", "generation_id", j.ID, "err", err)
			}
		}
	}

	// 3. In-flight counter resync arrives with the counter itself, in M3.
	return nil
}
