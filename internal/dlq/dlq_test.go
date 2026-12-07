package dlq_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/dlq"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/testutil"
)

type env struct {
	s    *store.Store
	db   *pgxpool.Pool
	rdb  *redis.Client
	q    *queue.Queue
	r    *dlq.Replayer
	tn   store.Tenant
	jobN int
}

func newEnv(t *testing.T) *env {
	t.Helper()
	s, db := testutil.Postgres(t)
	rdb := testutil.Redis(t) // also clears the DLQ stream
	tn := testutil.Tenant(t, db, "pro")
	t.Cleanup(func() { rdb.Del(context.Background(), admission.InFlightKey(tn.ID)) })
	q := queue.New(rdb)
	return &env{s: s, db: db, rdb: rdb, q: q, tn: tn,
		r: dlq.New(s, q, admission.New(rdb), slog.New(slog.DiscardHandler))}
}

// job creates a job; with failed, it runs once, fails permanently and is
// dead-lettered, as the worker would do it.
func (e *env) job(t *testing.T, failed bool) string {
	t.Helper()
	ctx := context.Background()
	e.jobN++
	g, _, err := e.s.CreateGeneration(ctx, store.NewGeneration{
		TenantID: e.tn.ID, IdempotencyKey: fmt.Sprintf("job-%d", e.jobN), RequestHash: []byte{1},
		Model: "mock-image-fast", Prompt: "p", Params: []byte(`{}`), Lane: "high",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.Exec(ctx, `DELETE FROM outbox WHERE generation_id = $1`, g.ID); err != nil {
		t.Fatal(err) // the relay published it
	}
	if !failed {
		return g.ID
	}
	a, j, err := e.s.Claim(ctx, g.ID, "w", 30*time.Second)
	if err != nil || a != store.ClaimRun {
		t.Fatalf("claim = (%v, %v)", a, err)
	}
	if err := e.s.Finish(ctx, store.Outcome{GenerationID: g.ID, WorkerID: "w", Attempt: j.Attempt,
		Status: store.StatusFailed, Outcome: store.OutcomePermanentError, Error: "provider down"}); err != nil {
		t.Fatal(err)
	}
	e.deadLetter(t, g.ID)
	return g.ID
}

func (e *env) deadLetter(t *testing.T, id string) {
	t.Helper()
	if err := e.q.DeadLetter(context.Background(), id, store.OutcomePermanentError, "provider down"); err != nil {
		t.Fatal(err)
	}
}

func (e *env) status(t *testing.T, id string) string {
	t.Helper()
	var s string
	if err := e.db.QueryRow(context.Background(), `SELECT status FROM generations WHERE id = $1`, id).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func (e *env) outboxRows(t *testing.T, id string) int {
	t.Helper()
	var n int
	if err := e.db.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE generation_id = $1`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (e *env) inflight(t *testing.T) int {
	t.Helper()
	n, err := e.rdb.Get(context.Background(), admission.InFlightKey(e.tn.ID)).Int()
	if err != nil && err != redis.Nil {
		t.Fatal(err)
	}
	return n
}

func TestReplay(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()

	a := e.job(t, true)
	b := e.job(t, true)
	// An entry whose job isn't failed: replayed earlier, and that replay
	// crashed before deleting the entry.
	stale := e.job(t, false)
	e.deadLetter(t, stale)
	// And one for a job that doesn't exist.
	e.deadLetter(t, "00000000-0000-0000-0000-000000000000")
	later := e.job(t, true)

	// limit 4: a, b, stale, missing. later waits for the next call.
	res, err := e.r.Replay(ctx, 4)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Replayed, []string{a, b}) || res.Skipped != 2 || res.Remaining != 1 {
		t.Errorf("result = %+v, want a and b replayed, 2 skipped, 1 remaining", res)
	}
	for _, id := range []string{a, b} {
		if s := e.status(t, id); s != store.StatusQueued {
			t.Errorf("replayed job is %s, want queued", s)
		}
		if n := e.outboxRows(t, id); n != 1 {
			t.Errorf("replayed job has %d outbox rows, want 1", n)
		}
	}
	if s, n := e.status(t, stale), e.outboxRows(t, stale); s != store.StatusQueued || n != 0 {
		t.Errorf("stale entry's job: %s with %d outbox rows; want it untouched", s, n)
	}
	if s := e.status(t, later); s != store.StatusFailed {
		t.Errorf("job past the limit is %s, want still failed", s)
	}
	if n := e.inflight(t); n != 2 {
		t.Errorf("in-flight counter = %d, want 2: only the replayed jobs", n)
	}

	res, err = e.r.Replay(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Replayed, []string{later}) || res.Skipped != 0 || res.Remaining != 0 {
		t.Errorf("second result = %+v, want later replayed and the DLQ empty", res)
	}

	res, err = e.r.Replay(ctx, 100)
	if err != nil || len(res.Replayed) != 0 || res.Remaining != 0 {
		t.Errorf("replay of an empty DLQ = (%+v, %v)", res, err)
	}
}

// Two admins press replay at the same moment: every job is replayed once,
// counted once, and the DLQ ends empty.
func TestConcurrentReplay(t *testing.T) {
	e := newEnv(t)
	var ids []string
	for range 10 {
		ids = append(ids, e.job(t, true))
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		replayed []string
	)
	start := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			<-start
			res, err := e.r.Replay(context.Background(), 100)
			if err != nil {
				t.Errorf("Replay: %v", err)
				return
			}
			mu.Lock()
			replayed = append(replayed, res.Replayed...)
			mu.Unlock()
		})
	}
	close(start)
	wg.Wait()

	slices.Sort(replayed)
	slices.Sort(ids)
	if !slices.Equal(replayed, ids) {
		t.Errorf("replayed %d jobs (%v), want each of the 10 exactly once", len(replayed), replayed)
	}
	if n := e.inflight(t); n != 10 {
		t.Errorf("in-flight counter = %d, want 10", n)
	}
	for _, id := range ids {
		if n := e.outboxRows(t, id); n != 1 {
			t.Errorf("%s has %d outbox rows, want 1", id, n)
		}
	}
	if n, _ := e.q.DeadLetterCount(context.Background()); n != 0 {
		t.Errorf("DLQ has %d entries left, want 0", n)
	}
}
