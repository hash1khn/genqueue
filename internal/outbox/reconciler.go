package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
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

// InFlight is the admission state the reconciler repairs. *admission.Admission
// implements it.
type InFlight interface {
	Release(ctx context.Context, tenantID string) error
	Resync(ctx context.Context, counts map[string]int) ([]admission.Drift, error)
}

// Events publishes a job's live status for SSE. *events.Publisher implements it.
type Events interface {
	Publish(ctx context.Context, generationID string, e events.Event) error
}

// Reconciler repairs state that Redis lost. Postgres is the source of truth,
// so anything missing from Redis can be rebuilt from it.
type Reconciler struct {
	db       *store.Store
	q        *queue.Queue
	inflight InFlight // nil: no counters to repair
	events   Events   // nil: no live events
	log      *slog.Logger
	cfg      ReconcilerConfig
	runID    string // last seen Redis run_id; a change means Redis restarted
}

func NewReconciler(db *store.Store, q *queue.Queue, inflight InFlight, ev Events, log *slog.Logger, cfg ReconcilerConfig) *Reconciler {
	return &Reconciler{db: db, q: q, inflight: inflight, events: ev, log: log.With("component", "reconciler"), cfg: cfg}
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
		reason := "lost_message"
		if threshold == 0 {
			reason = "redis_restart"
		}
		telemetry.ReconcilerReenqueued.WithLabelValues(reason).Add(float64(n))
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
		observeRecovered(j)
		if j.Status == store.StatusFailed {
			if err := r.q.DeadLetter(ctx, j.ID, store.OutcomeLeaseLost, j.LastError); err != nil {
				r.log.Error("dead-letter failed", "generation_id", j.ID, "err", err)
			}
		}
		if j.Status != store.StatusQueued && r.inflight != nil { // finished for good: free its slot
			if err := r.inflight.Release(ctx, j.TenantID); err != nil {
				r.log.Warn("release in-flight slot", "generation_id", j.ID, "err", err)
			}
		}
		r.publish(ctx, j)
	}

	// 3. In-flight counters: reset every tenant's to the count in Postgres.
	//    The release above is then redundant this cycle, but it is right
	//    straight away, rather than only after the count.
	if r.inflight == nil {
		return nil
	}
	counts, err := r.db.InFlightCounts(ctx)
	if err != nil {
		return err
	}
	drifts, err := r.inflight.Resync(ctx, counts)
	if err != nil {
		return err
	}
	for _, d := range drifts {
		r.log.Warn("in-flight counter had drifted; reset from Postgres", "tenant_id", d.TenantID, "was", d.Was, "now", d.Now)
	}
	return nil
}

// observeRecovered counts a recovered job: its dead worker's estimated GPU
// time as waste, and what became of it.
func observeRecovered(j store.Recovered) {
	telemetry.LeaseLost.WithLabelValues(j.Model).Inc()
	telemetry.GPUSeconds.WithLabelValues(j.Model, telemetry.TierOfLane(j.Lane), store.OutcomeLeaseLost).
		Add(float64(j.LostGPUMs) / 1000)
	switch j.Status {
	case store.StatusQueued:
		telemetry.ReconcilerReenqueued.WithLabelValues("abandoned_lease").Inc()
	case store.StatusFailed:
		telemetry.DLQ.WithLabelValues(j.Model, store.OutcomeLeaseLost).Inc()
	}
}

// publish announces what happened to a recovered job: done if it was failed
// or cancelled, a status event if it went back to the queue. Best effort, as
// everywhere: SSE clients read the real state from Postgres.
func (r *Reconciler) publish(ctx context.Context, j store.Recovered) {
	if r.events == nil {
		return
	}
	e := events.Done(j.Status, j.LastError)
	if j.Status == store.StatusQueued {
		e = events.Status(j.Status, 0, "")
	}
	if err := r.events.Publish(ctx, j.ID, e); err != nil {
		r.log.Debug("publish event", "generation_id", j.ID, "err", err)
	}
}
