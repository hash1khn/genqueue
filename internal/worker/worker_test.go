package worker

// End-to-end tests of the worker against real Postgres and Redis (from
// `make test`), with a fake provider and an in-memory uploader. Timings are
// scaled down: a 300ms lease and a 400ms XAUTOCLAIM threshold stand in for the
// real 30s and 60s, so a "long" job is 2 seconds instead of 90.

import (
	"bytes"
	"context"
	"fmt"
	"image/png"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/admission"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/outbox"
	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/testutil"
)

// --- fakes -----------------------------------------------------------------------

// fakeProvider counts calls per job and runs fn (or a plain delay) for each.
// Every call first reports the percentages in progress, if any.
type fakeProvider struct {
	mu       sync.Mutex
	calls    map[string]int
	delay    time.Duration
	progress []int
	fn       func(ctx context.Context, req provider.Request, call int) (provider.Result, error)
}

func (f *fakeProvider) Generate(ctx context.Context, req provider.Request, progress func(int)) (provider.Result, error) {
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[req.GenerationID]++
	call := f.calls[req.GenerationID]
	f.mu.Unlock()

	for _, pct := range f.progress {
		progress(pct)
	}

	if f.fn != nil {
		return f.fn(ctx, req, call)
	}
	start := time.Now()
	select {
	case <-time.After(f.delay):
	case <-ctx.Done():
		return provider.Result{}, ctx.Err()
	}
	return provider.Result{Data: bytes.NewReader([]byte("\x89PNG fake")), ContentType: "image/png", GPUTime: time.Since(start)}, nil
}

func (f *fakeProvider) callsFor(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[id]
}

type memUploader struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (u *memUploader) Put(_ context.Context, key, _ string, body io.Reader) error {
	b, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.objects == nil {
		u.objects = map[string][]byte{}
	}
	u.objects[key] = b
	return nil
}

func (u *memUploader) get(key string) ([]byte, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	b, ok := u.objects[key]
	return b, ok
}

// --- harness ---------------------------------------------------------------------

type env struct {
	s   *store.Store
	db  *pgxpool.Pool
	rdb *redis.Client
	q   *queue.Queue
	adm *admission.Admission
	tn  store.Tenant
	log *slog.Logger
}

func newEnv(t *testing.T) *env {
	t.Helper()
	s, db := testutil.Postgres(t)
	rdb := testutil.Redis(t)
	q := queue.New(rdb)
	if err := q.EnsureGroups(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Logs go to the test's output: shown with -v or when the test fails.
	log := slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelInfo}))
	tn := testutil.Tenant(t, db, "pro")
	t.Cleanup(func() { rdb.Del(context.Background(), admission.InFlightKey(tn.ID)) })
	return &env{s: s, db: db, rdb: rdb, q: q, adm: admission.New(rdb), tn: tn, log: log}
}

// inflight is the tenant's in-flight counter in Redis.
func (e *env) inflight(t *testing.T) int {
	t.Helper()
	n, err := e.rdb.Get(context.Background(), admission.InFlightKey(e.tn.ID)).Int()
	if err != nil && err != redis.Nil {
		t.Fatal(err)
	}
	return n
}

// fastConfig is the real config with every timing divided by ~100.
func fastConfig(id string) Config {
	return Config{
		ID:                id,
		Concurrency:       2,
		Block:             100 * time.Millisecond,
		LeaseTTL:          300 * time.Millisecond, // heartbeat every 100ms
		AutoclaimInterval: 50 * time.Millisecond,
		AutoclaimMinIdle:  400 * time.Millisecond,
		ShutdownGrace:     time.Second,
	}
}

// submit creates a job the way the API does (taking an in-flight slot) and
// publishes it the way the relay does.
func (e *env) submit(t *testing.T, model, key string) string {
	t.Helper()
	ctx := context.Background()
	if ok, err := e.adm.Acquire(ctx, e.tn.ID, 1000); err != nil || !ok {
		t.Fatalf("acquire slot: (%v, %v)", ok, err)
	}
	g, _, err := e.s.CreateGeneration(ctx, store.NewGeneration{
		TenantID: e.tn.ID, IdempotencyKey: key, RequestHash: []byte(key),
		Model: model, Prompt: "a lighthouse at dusk", Params: []byte(`{"width":64,"height":64}`), Lane: "high",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.NewRelay(e.s, e.q, e.log, time.Second).Once(ctx); err != nil {
		t.Fatal(err)
	}
	return g.ID
}

// startPool runs a worker until the test ends.
func (e *env) startPool(t *testing.T, cfg Config, p provider.Provider, up Uploader) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		New(cfg, Deps{
			DB: e.s, Queue: e.q, Provider: p, Outputs: up, Admission: e.adm, Events: events.NewPublisher(e.rdb), Log: e.log,
		}).Run(ctx) //nolint:errcheck
	}()
	t.Cleanup(func() { cancel(); <-done }) // runs before the tenant cleanup (LIFO)
}

// startRelay runs the relay loop, needed when a retry goes back through the outbox.
func (e *env) startRelay(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		outbox.NewRelay(e.s, e.q, e.log, 50*time.Millisecond).Run(ctx) //nolint:errcheck
	}()
	t.Cleanup(func() { cancel(); <-done })
}

type job struct {
	Status     string
	Attempts   int
	GPUMsTotal int64
	LeaseOwner *string
	OutputKey  *string
}

func (e *env) job(t *testing.T, id string) job {
	t.Helper()
	var j job
	if err := e.db.QueryRow(context.Background(), `
		SELECT status, attempts, gpu_ms_total, lease_owner, output_key FROM generations WHERE id = $1`, id,
	).Scan(&j.Status, &j.Attempts, &j.GPUMsTotal, &j.LeaseOwner, &j.OutputKey); err != nil {
		t.Fatal(err)
	}
	return j
}

type attempt struct {
	N         int
	Worker    string
	Outcome   *string
	GPUMs     int64
	Estimated bool
}

func (e *env) attempts(t *testing.T, id string) []attempt {
	t.Helper()
	rows, err := e.db.Query(context.Background(), `
		SELECT attempt, worker_id, outcome, gpu_ms, gpu_ms_estimated
		  FROM generation_attempts WHERE generation_id = $1 ORDER BY attempt`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []attempt
	for rows.Next() {
		var a attempt
		if err := rows.Scan(&a.N, &a.Worker, &a.Outcome, &a.GPUMs, &a.Estimated); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

// waitFor polls cond until it's true or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *env) waitStatus(t *testing.T, id, want string, timeout time.Duration) job {
	t.Helper()
	var j job
	waitFor(t, timeout, "status "+want, func() bool { j = e.job(t, id); return j.Status == want })
	return j
}

func (e *env) pending(t *testing.T) int64 {
	t.Helper()
	return e.rdb.XPending(context.Background(), queue.StreamHigh, queue.Group).Val().Count
}

func str(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// --- tests -----------------------------------------------------------------------

// M2 "done when" #1: queued → succeeded with a viewable image. Uses the real
// mock provider (100x faster), so the uploaded bytes are a real PNG.
func TestJobSucceedsWithRealPNG(t *testing.T) {
	e := newEnv(t)
	up := &memUploader{}
	e.startPool(t, fastConfig("w1"), provider.NewMock(0.01, 0), up)

	id := e.submit(t, "mock-image-fast", "ok")
	j := e.waitStatus(t, id, store.StatusSucceeded, 5*time.Second)

	wantKey := "outputs/" + id + ".png"
	if str(j.OutputKey) != wantKey || j.Attempts != 1 || j.LeaseOwner != nil {
		t.Errorf("job = %+v, want output %s, 1 attempt, lease cleared", j, wantKey)
	}
	body, ok := up.get(wantKey)
	if !ok {
		t.Fatalf("nothing uploaded at %s", wantKey)
	}
	img, err := png.Decode(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("uploaded output is not a valid PNG: %v", err)
	}
	if b := img.Bounds(); b.Dx() != 64 || b.Dy() != 64 {
		t.Errorf("image is %dx%d, want the requested 64x64", b.Dx(), b.Dy())
	}

	as := e.attempts(t, id)
	if len(as) != 1 || str(as[0].Outcome) != store.OutcomeSucceeded || as[0].Worker != "w1" || as[0].GPUMs <= 0 {
		t.Errorf("attempts = %+v", as)
	}
	if j.GPUMsTotal != as[0].GPUMs {
		t.Errorf("gpu_ms_total = %d, attempt gpu_ms = %d", j.GPUMsTotal, as[0].GPUMs)
	}
	// Acked and deleted: nothing pending, nothing left in the stream.
	waitFor(t, time.Second, "message acked", func() bool { return e.pending(t) == 0 })
	if n := e.rdb.XLen(context.Background(), queue.StreamHigh).Val(); n != 0 {
		t.Errorf("stream still holds %d entries", n)
	}
}

// M2 "done when" #3 (interview question 9): a job that runs much longer than
// the XAUTOCLAIM idle threshold is never handed to a second worker, because
// its heartbeat keeps resetting the message's idle time.
func TestLongJobIsNeverRunTwice(t *testing.T) {
	e := newEnv(t)
	prov := &fakeProvider{delay: 2 * time.Second} // 5x AutoclaimMinIdle
	up := &memUploader{}
	e.startPool(t, fastConfig("a"), prov, up)
	e.startPool(t, fastConfig("b"), prov, up)

	id := e.submit(t, "mock-image-slow", "long")
	owner := str(e.waitStatus(t, id, store.StatusRunning, 2*time.Second).LeaseOwner)

	// While it runs, the message must stay with the worker running it and never
	// be redelivered. (Even without the idle-time reset the job would only run
	// once, because the second worker's claim sees a live lease and backs off.
	// The reset is what stops the message bouncing between workers meanwhile.)
	for deadline := time.Now().Add(6 * time.Second); e.job(t, id).Status == store.StatusRunning; {
		if time.Now().After(deadline) {
			t.Fatal("job still running after 6s")
		}
		p := e.rdb.XPendingExt(context.Background(), &redis.XPendingExtArgs{
			Stream: queue.StreamHigh, Group: queue.Group, Start: "-", End: "+", Count: 10,
		}).Val()
		if len(p) == 1 && (p[0].Consumer != owner || p[0].RetryCount != 1) {
			t.Fatalf("message moved while its job was running: consumer %s (owner %s), delivered %d times",
				p[0].Consumer, owner, p[0].RetryCount)
		}
		time.Sleep(50 * time.Millisecond)
	}
	j := e.waitStatus(t, id, store.StatusSucceeded, 6*time.Second)

	if n := prov.callsFor(id); n != 1 {
		t.Errorf("provider ran the job %d times, want 1", n)
	}
	if j.Attempts != 1 || len(e.attempts(t, id)) != 1 {
		t.Errorf("attempts = %d (rows %d), want 1", j.Attempts, len(e.attempts(t, id)))
	}
}

// M2 "done when" #2 (interview question 1): a worker is killed mid-job. Another
// worker takes the message over with XAUTOCLAIM, reclaims the job once the
// lease has expired, and finishes it. The dead attempt is recorded as
// lease_lost with an estimated GPU time, and that time is counted.
func TestCrashedWorkersJobIsFinishedByAnother(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	cfg := fastConfig("survivor")
	id := e.submit(t, "mock-image-fast", "crash")

	// The doomed worker: reads the message, claims the job, heartbeats once
	// after 200ms of "work", then dies (no ack, no more heartbeats).
	msgs, err := e.q.ReadNow(ctx, "doomed", queue.StreamHigh)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("doomed worker read = (%v, %v)", msgs, err)
	}
	if a, _, err := e.s.Claim(ctx, id, "doomed", cfg.LeaseTTL); err != nil || a != store.ClaimRun {
		t.Fatalf("doomed claim = (%v, %v)", a, err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := e.s.Heartbeat(ctx, id, "doomed", cfg.LeaseTTL); err != nil {
		t.Fatal(err)
	}

	// Only now does the survivor start. Its first XAUTOCLAIM may find the lease
	// still live (ClaimBusy, message left pending); a later one reclaims it.
	prov := &fakeProvider{delay: 50 * time.Millisecond}
	up := &memUploader{}
	e.startPool(t, cfg, prov, up)
	j := e.waitStatus(t, id, store.StatusSucceeded, 5*time.Second)

	as := e.attempts(t, id)
	if len(as) != 2 {
		t.Fatalf("attempts = %+v, want 2", as)
	}
	lost, won := as[0], as[1]
	if lost.Worker != "doomed" || str(lost.Outcome) != store.OutcomeLeaseLost || !lost.Estimated {
		t.Errorf("attempt 1 = %+v, want doomed / lease_lost / estimated", lost)
	}
	// It worked ~200ms before its last heartbeat; that is the estimate.
	if lost.GPUMs < 150 || lost.GPUMs > 1000 {
		t.Errorf("lost attempt gpu_ms = %d, want about 200", lost.GPUMs)
	}
	if won.Worker != "survivor" || str(won.Outcome) != store.OutcomeSucceeded {
		t.Errorf("attempt 2 = %+v, want survivor / succeeded", won)
	}
	if j.GPUMsTotal != lost.GPUMs+won.GPUMs {
		t.Errorf("gpu_ms_total = %d, want %d + %d (the lost attempt's GPU time counts too)", j.GPUMsTotal, lost.GPUMs, won.GPUMs)
	}
	if prov.callsFor(id) != 1 {
		t.Errorf("survivor ran the job %d times, want 1", prov.callsFor(id))
	}
	waitFor(t, time.Second, "message acked", func() bool { return e.pending(t) == 0 })
}

// Interview question 8: a worker loses its lease while it's still running (it
// stalled, and another worker took over). It must not overwrite the new
// owner's job state, must not ack, and must record its own GPU time.
func TestLeaseLostIsFenced(t *testing.T) {
	// Errorf, not Fatal: it's also called from the worker's goroutine.
	stealLease := func(t *testing.T, e *env, id string) {
		t.Helper()
		if _, err := e.db.Exec(context.Background(),
			`UPDATE generations SET lease_owner = 'usurper' WHERE id = $1`, id); err != nil {
			t.Errorf("steal lease: %v", err)
		}
	}
	check := func(t *testing.T, e *env, id string) {
		t.Helper()
		var as []attempt
		waitFor(t, 3*time.Second, "attempt closed as lease_lost", func() bool {
			as = e.attempts(t, id)
			return len(as) == 1 && as[0].Outcome != nil
		})
		if str(as[0].Outcome) != store.OutcomeLeaseLost || as[0].Estimated || as[0].GPUMs <= 0 {
			t.Errorf("attempt = %+v, want lease_lost with measured (not estimated) GPU time", as[0])
		}
		// The usurper's view of the job is untouched.
		j := e.job(t, id)
		if j.Status != store.StatusRunning || str(j.LeaseOwner) != "usurper" || j.OutputKey != nil {
			t.Errorf("job = %+v; the fenced-out worker changed it", j)
		}
		if j.GPUMsTotal != as[0].GPUMs {
			t.Errorf("gpu_ms_total = %d, want the attempt's %d", j.GPUMsTotal, as[0].GPUMs)
		}
		// Not acked: the message belongs to whoever owns the job now.
		if n := e.pending(t); n != 1 {
			t.Errorf("pending messages = %d, want 1 (not acked)", n)
		}
	}
	cfg := fastConfig("stalled")
	cfg.AutoclaimMinIdle = time.Minute // keep XAUTOCLAIM out of this test

	t.Run("caught by heartbeat", func(t *testing.T) {
		e := newEnv(t)
		prov := &fakeProvider{delay: 5 * time.Second}
		e.startPool(t, cfg, prov, &memUploader{})
		id := e.submit(t, "mock-image-fast", "hb")
		waitFor(t, 2*time.Second, "job running", func() bool { return e.job(t, id).Status == store.StatusRunning })

		stealLease(t, e, id)
		check(t, e, id)
		if prov.callsFor(id) != 1 {
			t.Errorf("provider calls = %d", prov.callsFor(id))
		}
	})

	t.Run("caught by the fenced outcome write", func(t *testing.T) {
		// The lease is lost between the last heartbeat and Finish: the
		// GC-pause case. Only the WHERE lease_owner = ... fence stops it.
		e := newEnv(t)
		prov := &fakeProvider{fn: func(ctx context.Context, req provider.Request, _ int) (provider.Result, error) {
			time.Sleep(20 * time.Millisecond) // well inside the first heartbeat interval
			stealLease(t, e, req.GenerationID)
			return provider.Result{Data: bytes.NewReader([]byte("img")), ContentType: "image/png", GPUTime: 20 * time.Millisecond}, nil
		}}
		up := &memUploader{}
		e.startPool(t, cfg, prov, up)
		id := e.submit(t, "mock-image-fast", "fence")
		check(t, e, id)
		// The upload happened (it precedes Finish), but at the job's deterministic
		// key, so the real owner's upload simply overwrites it: no orphan object.
		if _, ok := up.get("outputs/" + id + ".png"); !ok {
			t.Errorf("expected the upload at the deterministic key")
		}
	})
}

// A transient failure goes back through the outbox (a durable delayed retry)
// and the second attempt succeeds.
func TestTransientFailureIsRetried(t *testing.T) {
	e := newEnv(t)
	e.startRelay(t)
	prov := &fakeProvider{fn: func(_ context.Context, _ provider.Request, call int) (provider.Result, error) {
		if call == 1 {
			return provider.Result{}, fmt.Errorf("GPU out of memory: %w", provider.ErrTransient)
		}
		return provider.Result{Data: bytes.NewReader([]byte("img")), ContentType: "image/png", GPUTime: time.Millisecond}, nil
	}}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})

	id := e.submit(t, "mock-image-fast", "flaky")
	// Backoff for attempt 1 is random in [0, 2s).
	j := e.waitStatus(t, id, store.StatusSucceeded, 6*time.Second)

	as := e.attempts(t, id)
	if j.Attempts != 2 || len(as) != 2 ||
		str(as[0].Outcome) != store.OutcomeTransientError || str(as[1].Outcome) != store.OutcomeSucceeded {
		t.Errorf("job = %+v, attempts = %+v; want transient_error then succeeded", j, as)
	}
}

// A permanent failure is not retried: failed at once, and copied to the DLQ.
func TestPermanentFailureGoesToDLQ(t *testing.T) {
	e := newEnv(t)
	prov := &fakeProvider{fn: func(context.Context, provider.Request, int) (provider.Result, error) {
		return provider.Result{}, fmt.Errorf("content policy: %w", provider.ErrPermanent)
	}}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})

	id := e.submit(t, "mock-image-fast", "bad")
	j := e.waitStatus(t, id, store.StatusFailed, 3*time.Second)
	if j.Attempts != 1 || prov.callsFor(id) != 1 {
		t.Errorf("job = %+v, provider calls = %d; a permanent error must not be retried", j, prov.callsFor(id))
	}
	waitFor(t, time.Second, "DLQ entry", func() bool {
		return e.rdb.XLen(context.Background(), queue.StreamDead).Val() == 1
	})
	entry := e.rdb.XRange(context.Background(), queue.StreamDead, "-", "+").Val()[0].Values
	if entry["generation_id"] != id || entry["reason"] != store.OutcomePermanentError {
		t.Errorf("DLQ entry = %v", entry)
	}
}

// A poison job kills its worker every time. When the worker dies on the last
// attempt, the next worker to get the message fails the job instead of running
// it again: failed, copied to the DLQ as lease_lost, and its slot freed.
func TestPoisonJobGoesToDLQ(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.holdOtherSlot(t)
	id := e.submit(t, "mock-image-fast", "poison")
	// One attempt allowed, so the attempt the doomed worker starts is the last.
	if _, err := e.db.Exec(ctx, `UPDATE generations SET max_attempts = 1 WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	cfg := fastConfig("survivor")
	msgs, err := e.q.ReadNow(ctx, "doomed", queue.StreamHigh)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("read: %v, %d messages", err, len(msgs))
	}
	if a, _, err := e.s.Claim(ctx, id, "doomed", cfg.LeaseTTL); err != nil || a != store.ClaimRun {
		t.Fatalf("claim = (%v, %v)", a, err)
	}
	// "doomed" dies: no heartbeat, no outcome. The survivor takes the message
	// over once its idle time runs out and the lease has expired.
	prov := &fakeProvider{}
	e.startPool(t, cfg, prov, &memUploader{})

	j := e.waitStatus(t, id, store.StatusFailed, 3*time.Second)
	if j.Attempts != 1 || prov.callsFor(id) != 0 {
		t.Errorf("job = %+v, provider calls = %d; the poison job must not run again", j, prov.callsFor(id))
	}
	waitFor(t, time.Second, "DLQ entry", func() bool {
		return e.rdb.XLen(ctx, queue.StreamDead).Val() == 1
	})
	entry := e.rdb.XRange(ctx, queue.StreamDead, "-", "+").Val()[0].Values
	if entry["generation_id"] != id || entry["reason"] != store.OutcomeLeaseLost {
		t.Errorf("DLQ entry = %v", entry)
	}
	e.waitInflight(t, 1)
}

// --- unit tests ------------------------------------------------------------------

func TestBackoffFullJitter(t *testing.T) {
	for attempt := 1; attempt <= 10; attempt++ {
		ceiling := min(60*time.Second, time.Second<<attempt)
		var maxSeen time.Duration
		for range 2000 {
			d := backoff(attempt)
			if d < 0 || d >= ceiling {
				t.Fatalf("backoff(%d) = %s, outside [0, %s)", attempt, d, ceiling)
			}
			maxSeen = max(maxSeen, d)
		}
		// Full jitter uses the whole range, not just the bottom of it.
		if maxSeen < ceiling/2 {
			t.Errorf("backoff(%d): largest of 2000 samples was %s, ceiling %s", attempt, maxSeen, ceiling)
		}
	}
}

func TestLaneOrderIsFourToOne(t *testing.T) {
	highFirst := 0
	for n := range 100 {
		first, second := laneOrder(n)
		if first == second {
			t.Fatalf("laneOrder(%d) returned the same lane twice", n)
		}
		if first == queue.StreamHigh {
			highFirst++
		}
	}
	if highFirst != 80 {
		t.Errorf("high lane first %d of 100 times, want 80", highFirst)
	}
}

func TestRetryOrFail(t *testing.T) {
	var o store.Outcome
	retryOrFail(&o, store.ClaimedJob{Attempt: 1, MaxAttempts: 4}, store.OutcomeTimeout, "slow")
	if o.Status != store.StatusRetryScheduled || o.Outcome != store.OutcomeTimeout {
		t.Errorf("attempt 1 of 4: %+v, want retry_scheduled", o)
	}
	o = store.Outcome{}
	retryOrFail(&o, store.ClaimedJob{Attempt: 4, MaxAttempts: 4}, store.OutcomeTransientError, "oom")
	if o.Status != store.StatusFailed || o.Error != "attempts exhausted: oom" {
		t.Errorf("attempt 4 of 4: %+v, want failed", o)
	}
}
