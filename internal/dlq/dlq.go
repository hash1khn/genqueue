// Package dlq replays dead-lettered jobs: the admin's "try these again" after
// whatever made them fail (a provider outage, a bug) has been fixed. See
// docs/ARCHITECTURE.md §6, Ops.
//
// The DLQ stream (gen:q:dead) is only the to-do list. Postgres decides: an
// entry whose job isn't failed any more is removed without replaying it. That
// makes a replay safe to repeat, and safe to run twice at once.
package dlq

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// Store requeues a failed job. *store.Store satisfies it.
type Store interface {
	ReplayFailed(ctx context.Context, id string) (store.Replayed, bool, error)
}

// Queue reads and removes DLQ entries. *queue.Queue satisfies it.
type Queue interface {
	DeadLetters(ctx context.Context, count int64) ([]queue.DeadLetterEntry, error)
	DeleteDeadLetter(ctx context.Context, id string) error
	DeadLetterCount(ctx context.Context) (int64, error)
}

// InFlight counts a replayed job against its tenant. *admission.Admission satisfies it.
type InFlight interface {
	Readmit(ctx context.Context, tenantID string) error
}

// Result is what one replay did.
type Result struct {
	Replayed  []string `json:"replayed"`  // IDs of the jobs put back in the queue
	Skipped   int      `json:"skipped"`   // entries whose job wasn't failed any more: removed, not replayed
	Remaining int64    `json:"remaining"` // DLQ entries left after this replay
}

// Replayer replays DLQ entries.
type Replayer struct {
	store    Store
	q        Queue
	inflight InFlight
	log      *slog.Logger
}

func New(s Store, q Queue, inflight InFlight, log *slog.Logger) *Replayer {
	return &Replayer{store: s, q: q, inflight: inflight, log: log}
}

// Replay replays up to limit DLQ entries, oldest first. For each one:
//
//  1. Postgres: the job becomes queued, with an outbox row (one transaction).
//  2. Redis: count it in the tenant's in-flight counter.
//  3. Redis: delete the DLQ entry.
//
// A crash between steps is harmless. After 1, the job runs anyway (the relay
// publishes the outbox row) and the reconciler's resync fixes the counter.
// After 2, the entry is still there, so the next replay finds the job queued,
// skips it and deletes the entry.
//
// If a step fails, Replay stops and returns what it had done with the error.
func (r *Replayer) Replay(ctx context.Context, limit int) (Result, error) {
	res := Result{Replayed: []string{}} // [] rather than null in the JSON
	entries, err := r.q.DeadLetters(ctx, int64(limit))
	if err != nil {
		return res, err
	}
	for _, e := range entries {
		job, ok, err := r.store.ReplayFailed(ctx, e.GenerationID)
		if err != nil {
			return res, fmt.Errorf("replay %s: %w", e.GenerationID, err)
		}
		if ok {
			if err := r.inflight.Readmit(ctx, job.TenantID); err != nil {
				// Not fatal: the job is queued and will run. The counter is one
				// low until the reconciler resyncs it.
				r.log.Warn("replayed job not counted in flight", "generation_id", e.GenerationID, "err", err)
			}
			res.Replayed = append(res.Replayed, e.GenerationID)
			r.log.Info("replayed dead-lettered job", "generation_id", e.GenerationID,
				"tenant_id", job.TenantID, "reason", e.Reason)
		} else {
			res.Skipped++
		}
		if err := r.q.DeleteDeadLetter(ctx, e.ID); err != nil {
			return res, err
		}
	}
	res.Remaining, err = r.q.DeadLetterCount(ctx)
	return res, err
}
