// Package outbox moves jobs from Postgres into Redis: the relay publishes
// outbox rows to the lanes, and the reconciler repairs anything that fell
// through the cracks. See docs/ARCHITECTURE.md §4.2.
package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// Relay polls the outbox table and publishes due rows.
type Relay struct {
	db       *store.Store
	q        *queue.Queue
	log      *slog.Logger
	interval time.Duration
	batch    int
}

func NewRelay(db *store.Store, q *queue.Queue, log *slog.Logger, interval time.Duration) *Relay {
	return &Relay{db: db, q: q, log: log.With("component", "relay"), interval: interval, batch: 100}
}

// Run publishes until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) error {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		n, err := r.Once(ctx)
		if err != nil && ctx.Err() == nil {
			r.log.Error("relay batch failed", "err", err)
		}
		if n == r.batch {
			continue // a full batch means more are waiting: go again without sleeping
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Once publishes one batch and returns how many rows it published.
func (r *Relay) Once(ctx context.Context) (int, error) {
	n, err := r.db.RelayOutbox(ctx, r.batch, func(ctx context.Context, row store.OutboxRow) error {
		_, err := r.q.Publish(ctx, queue.Job{
			GenerationID: row.GenerationID, Lane: row.Lane, Attempt: row.Attempt, Traceparent: row.Traceparent,
		})
		return err
	})
	if n > 0 {
		r.log.Debug("published", "count", n)
	}
	return n, err
}
