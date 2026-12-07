package outbox

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/testutil"
)

// The in-flight counter goes wrong in the ways it can in production, and one
// reconcile puts it right from Postgres.
func TestReconcileRepairsInFlightCounter(t *testing.T) {
	s, db := testutil.Postgres(t)
	rdb := testutil.Redis(t)
	tn := testutil.Tenant(t, db, "pro")
	ctx := context.Background()
	adm := admission.New(rdb)
	t.Cleanup(func() { rdb.Del(ctx, admission.InFlightKey(tn.ID)) })

	newJob := func(key string) string {
		g, _, err := s.CreateGeneration(ctx, store.NewGeneration{
			TenantID: tn.ID, IdempotencyKey: key, RequestHash: []byte(key),
			Model: "mock-image-fast", Prompt: "p", Params: []byte(`{}`), Lane: "high",
		})
		if err != nil {
			t.Fatal(err)
		}
		return g.ID
	}

	// Two jobs waiting: Postgres says 2 in flight.
	newJob("a")
	newJob("b")
	// A third, running on a worker that died after its job was cancelled. The
	// reconciler finds the abandoned lease, cancels the job and frees its slot.
	dead := newJob("c")
	if a, _, err := s.Claim(ctx, dead, "dead-worker", 30*time.Second); err != nil || a != store.ClaimRun {
		t.Fatalf("claim = (%v, %v)", a, err)
	}
	if _, err := s.Cancel(ctx, tn.ID, dead, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `UPDATE generations SET lease_expires_at = now() - interval '1 hour' WHERE id = $1`, dead); err != nil {
		t.Fatal(err)
	}
	// Redis says 9: an API crashed after taking slots, and releases were lost.
	if err := rdb.Set(ctx, admission.InFlightKey(tn.ID), 9, 0).Err(); err != nil {
		t.Fatal(err)
	}

	r := NewReconciler(s, queue.New(rdb), adm, slog.New(slog.DiscardHandler), ReconcilerConfig{
		Interval: time.Hour, QueuedAfter: time.Hour, LeaseAfter: time.Minute, LeaseTTL: 30 * time.Second,
	})
	if err := r.reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	var status string
	if err := db.QueryRow(ctx, `SELECT status FROM generations WHERE id = $1`, dead).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != store.StatusCancelled {
		t.Errorf("abandoned cancel-requested job is %s, want cancelled", status)
	}
	if n, err := rdb.Get(ctx, admission.InFlightKey(tn.ID)).Int(); err != nil || n != 2 {
		t.Errorf("in-flight counter = (%d, %v), want 2: the two queued jobs", n, err)
	}
}
