package verify

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/testutil"
)

// failed returns the names of the checks that failed.
func failed(t *testing.T, v Verifier) []string {
	t.Helper()
	results, err := v.Check(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range results {
		if !r.OK {
			out = append(out, r.Name+": "+r.Detail)
		}
	}
	return out
}

// Each invariant catches the breakage it exists for, and a job that went
// through its life properly passes all of them.
func TestVerify(t *testing.T) {
	s, db := testutil.Postgres(t)
	rdb := testutil.Redis(t)
	tn := testutil.Tenant(t, db, "pro")
	ctx := context.Background()
	adm := admission.New(rdb)
	t.Cleanup(func() { rdb.Del(ctx, admission.InFlightKey(tn.ID)) })
	v := Verifier{DB: s, Redis: rdb, Tenant: tn.ID}

	if f := failed(t, v); len(f) != 0 {
		t.Fatalf("a tenant with no jobs fails: %v", f)
	}

	// Admitted: in flight, slot taken, outbox row waiting.
	if ok, err := adm.Acquire(ctx, tn.ID, 10); err != nil || !ok {
		t.Fatalf("acquire = (%v, %v)", ok, err)
	}
	g, _, err := s.CreateGeneration(ctx, store.NewGeneration{
		TenantID: tn.ID, IdempotencyKey: "v", RequestHash: []byte("v"),
		Model: "mock-image-fast", Prompt: "p", Params: []byte(`{}`), Lane: "high",
	})
	if err != nil {
		t.Fatal(err)
	}
	f := strings.Join(failed(t, v), "\n")
	for _, want := range []string{"every admitted job is terminal: still in flight: 1 queued", "the outbox is empty: 1 outbox rows"} {
		if !strings.Contains(f, want) {
			t.Errorf("with a queued job, failures =\n%s\nwant one containing %q", f, want)
		}
	}
	if idle, err := v.WaitIdle(ctx, 50*time.Millisecond, 10*time.Millisecond); err != nil || idle {
		t.Errorf("WaitIdle = (%v, %v), want not idle", idle, err)
	}

	// Run it to the end the way the relay and a worker do, but "forget" to free the slot.
	if _, err := db.Exec(ctx, `DELETE FROM outbox WHERE generation_id = $1`, g.ID); err != nil {
		t.Fatal(err)
	}
	if a, _, err := s.Claim(ctx, g.ID, "w", 30*time.Second); err != nil || a != store.ClaimRun {
		t.Fatalf("claim = (%v, %v)", a, err)
	}
	if got := strings.Join(failed(t, v), "\n"); !strings.Contains(got, "no attempt is left open: 1 attempt rows") {
		t.Errorf("while running, failures =\n%s\nwant the open attempt", got)
	}
	if err := s.Finish(ctx, store.Outcome{GenerationID: g.ID, WorkerID: "w", Attempt: 1,
		Status: store.StatusSucceeded, Outcome: store.OutcomeSucceeded, GPUMs: 1200}); err != nil {
		t.Fatal(err)
	}
	if got := failed(t, v); len(got) != 1 || !strings.Contains(got[0], "redis 1, postgres 0") {
		t.Errorf("leaked slot: failures = %v, want only the counter drift", got)
	}

	if err := adm.Release(ctx, tn.ID); err != nil {
		t.Fatal(err)
	}
	if got := failed(t, v); len(got) != 0 {
		t.Errorf("finished job fails: %v", got)
	}

	// A double-counted attempt.
	if _, err := db.Exec(ctx, `UPDATE generations SET gpu_ms_total = gpu_ms_total * 2 WHERE id = $1`, g.ID); err != nil {
		t.Fatal(err)
	}
	if got := failed(t, v); len(got) != 1 || !strings.Contains(got[0], g.ID) {
		t.Errorf("doubled gpu_ms_total: failures = %v, want the job named", got)
	}
}

// Whole-system mode also checks the lanes: an unacked message is a failure.
func TestVerifyStreams(t *testing.T) {
	s, _ := testutil.Postgres(t)
	rdb := testutil.Redis(t)
	ctx := context.Background()
	v := Verifier{DB: s, Redis: rdb}

	results, err := v.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if last := results[len(results)-1]; last.Name != "the lanes are drained" || !last.OK {
		t.Fatalf("empty lanes: %+v", last)
	}

	if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: queue.StreamLow, Values: map[string]any{"generation_id": "x"}}).Err(); err != nil {
		t.Fatal(err)
	}
	results, err = v.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if last := results[len(results)-1]; last.OK || !strings.Contains(last.Detail, "gen:q:low: 1 entries") {
		t.Errorf("a message left on the low lane: %+v", last)
	}
}
