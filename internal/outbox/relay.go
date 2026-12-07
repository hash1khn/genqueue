// Package outbox moves jobs from Postgres into Redis: the relay publishes
// outbox rows to the lanes, and the reconciler repairs anything that fell
// through the cracks. See docs/ARCHITECTURE.md §4.2.
package outbox

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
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
		// Continue the trace the row carries (the API's request, or the attempt
		// that scheduled this retry). A row without one starts a new trace.
		ctx = telemetry.WithTraceparent(ctx, row.Traceparent)
		attrs := trace.WithAttributes(attribute.String("generation_id", row.GenerationID), attribute.String("lane", row.Lane))

		// The time the row sat in the outbox, as a span that ends now. Its start
		// comes from Postgres's clock and its end from ours; on one machine (or
		// with NTP) the skew is far below what the span shows.
		_, wait := telemetry.Tracer().Start(ctx, "outbox.wait", trace.WithTimestamp(row.AvailableAt), attrs)
		wait.End()

		ctx, span := telemetry.Tracer().Start(ctx, "queue.publish", trace.WithSpanKind(trace.SpanKindProducer), attrs)
		_, err := r.q.Publish(ctx, queue.Job{
			GenerationID: row.GenerationID, Lane: row.Lane, Attempt: row.Attempt,
			Traceparent: telemetry.Traceparent(ctx), // the worker's spans become children of this one
		})
		telemetry.EndSpan(span, err)
		return err
	})
	if n > 0 {
		r.log.Debug("published", "count", n)
	}
	return n, err
}
