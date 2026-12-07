package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

const ttl = 30 * time.Second

func TestDecideClaim(t *testing.T) {
	tests := []struct {
		name      string
		row       claimRow
		want      ClaimAction
		wantClose bool
	}{
		{"queued", claimRow{Status: StatusQueued, MaxAttempts: 4}, ClaimRun, false},
		{"running, live lease", claimRow{Status: StatusRunning, Attempts: 1, MaxAttempts: 4}, ClaimBusy, false},
		{"running, live lease, cancel requested (the live worker handles it)",
			claimRow{Status: StatusRunning, Attempts: 1, MaxAttempts: 4, CancelRequested: true}, ClaimBusy, false},
		{"running, lease expired", claimRow{Status: StatusRunning, Attempts: 1, MaxAttempts: 4, LeaseExpired: true}, ClaimRun, true},
		{"running, lease expired, attempts exhausted (poison job)",
			claimRow{Status: StatusRunning, Attempts: 4, MaxAttempts: 4, LeaseExpired: true}, ClaimFailed, true},
		{"running, lease expired, cancel requested",
			claimRow{Status: StatusRunning, Attempts: 1, MaxAttempts: 4, LeaseExpired: true, CancelRequested: true}, ClaimCancelled, true},
		{"cancel beats exhausted attempts",
			claimRow{Status: StatusRunning, Attempts: 4, MaxAttempts: 4, LeaseExpired: true, CancelRequested: true}, ClaimCancelled, true},
		{"retry_scheduled", claimRow{Status: StatusRetryScheduled}, ClaimStale, false},
		{"succeeded", claimRow{Status: StatusSucceeded}, ClaimStale, false},
		{"failed", claimRow{Status: StatusFailed}, ClaimStale, false},
		{"cancelled", claimRow{Status: StatusCancelled}, ClaimStale, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, gotClose := decideClaim(tt.row)
			if got != tt.want || gotClose != tt.wantClose {
				t.Errorf("decideClaim(%+v) = (%v, close=%v), want (%v, close=%v)", tt.row, got, gotClose, tt.want, tt.wantClose)
			}
		})
	}
}

// --- helpers -------------------------------------------------------------------

func exec(t *testing.T, s *Store, sql string, args ...any) {
	t.Helper()
	if _, err := s.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

func create(t *testing.T, s *Store, tenantID, key string) Generation {
	t.Helper()
	g, _, err := s.CreateGeneration(context.Background(), newGen(tenantID, key))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func claim(t *testing.T, s *Store, id, worker string, want ClaimAction) ClaimedJob {
	t.Helper()
	got, job, err := s.Claim(context.Background(), id, worker, ttl)
	if err != nil {
		t.Fatalf("Claim(%s): %v", worker, err)
	}
	if got != want {
		t.Fatalf("Claim(%s) = %v, want %v", worker, got, want)
	}
	return job
}

// expireLease makes it look like the current attempt started `ran` ago and
// its worker stopped heartbeating: the lease ran out a second ago.
func expireLease(t *testing.T, s *Store, id string, ran time.Duration) {
	t.Helper()
	exec(t, s, `UPDATE generation_attempts SET started_at = now() - $2::bigint * interval '1 millisecond'
	             WHERE generation_id = $1 AND outcome IS NULL`, id, ran.Milliseconds())
	exec(t, s, `UPDATE generations SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
}

type jobState struct {
	Status     string
	Attempts   int
	GPUMsTotal int64
	LeaseOwner *string
	LastError  *string
}

func state(t *testing.T, s *Store, id string) jobState {
	t.Helper()
	var j jobState
	if err := s.pool.QueryRow(context.Background(), `
		SELECT status, attempts, gpu_ms_total, lease_owner, last_error FROM generations WHERE id = $1`, id,
	).Scan(&j.Status, &j.Attempts, &j.GPUMsTotal, &j.LeaseOwner, &j.LastError); err != nil {
		t.Fatal(err)
	}
	return j
}

type attemptState struct {
	Outcome   *string
	GPUMs     int64
	Estimated bool
}

func attemptRow(t *testing.T, s *Store, id string, n int) attemptState {
	t.Helper()
	var a attemptState
	if err := s.pool.QueryRow(context.Background(), `
		SELECT outcome, gpu_ms, gpu_ms_estimated FROM generation_attempts WHERE generation_id = $1 AND attempt = $2`, id, n,
	).Scan(&a.Outcome, &a.GPUMs, &a.Estimated); err != nil {
		t.Fatalf("attempt %d: %v", n, err)
	}
	return a
}

func outboxRows(t *testing.T, s *Store, id string) int {
	t.Helper()
	var n int
	if err := s.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE generation_id = $1`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func deref(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return *p
}

// --- tests -----------------------------------------------------------------------

func TestClaimLifecycle(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := create(t, s, tn.ID, "k1")

	job := claim(t, s, g.ID, "w1", ClaimRun)
	if job.Attempt != 1 || job.MaxAttempts != 4 || job.Model != "mock-image-fast" {
		t.Errorf("claimed job = %+v", job)
	}
	if a := attemptRow(t, s, g.ID, 1); a.Outcome != nil {
		t.Errorf("attempt row should be open at claim time, outcome = %s", deref(a.Outcome))
	}

	// A duplicate message while w1 holds a live lease: leave it alone.
	claim(t, s, g.ID, "w2", ClaimBusy)

	if cancel, err := s.Heartbeat(ctx, g.ID, "w1", ttl); err != nil || cancel {
		t.Errorf("Heartbeat(owner) = (%v, %v), want (false, nil)", cancel, err)
	}
	if _, err := s.Heartbeat(ctx, g.ID, "w2", ttl); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Heartbeat(non-owner) err = %v, want ErrLeaseLost", err)
	}

	err := s.Finish(ctx, Outcome{
		GenerationID: g.ID, WorkerID: "w1", Attempt: 1,
		Status: StatusSucceeded, Outcome: OutcomeSucceeded, GPUMs: 1500, OutputKey: "outputs/x.png",
	})
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	st := state(t, s, g.ID)
	if st.Status != StatusSucceeded || st.GPUMsTotal != 1500 || st.LeaseOwner != nil {
		t.Errorf("after success: %+v", st)
	}
	if a := attemptRow(t, s, g.ID, 1); deref(a.Outcome) != OutcomeSucceeded || a.GPUMs != 1500 || a.Estimated {
		t.Errorf("attempt 1 = %+v", a)
	}

	// The message redelivered after success: stale.
	claim(t, s, g.ID, "w2", ClaimStale)
}

// TestReclaimAndFencing: w1 stalls past its lease, w2 reclaims the job, then
// w1 wakes up and tries to write its result. The fence must reject it, and
// w1's GPU time must replace the estimate, not be counted twice.
func TestReclaimAndFencing(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := create(t, s, tn.ID, "k1")

	claim(t, s, g.ID, "w1", ClaimRun)
	// w1 started 60s ago; its lease (30s) expired 1s ago, so its last heartbeat
	// was 31s ago and the estimate is about 60 − 31 = 29s.
	expireLease(t, s, g.ID, 60*time.Second)

	job := claim(t, s, g.ID, "w2", ClaimRun)
	if job.Attempt != 2 {
		t.Fatalf("reclaim attempt = %d, want 2", job.Attempt)
	}
	a1 := attemptRow(t, s, g.ID, 1)
	if deref(a1.Outcome) != OutcomeLeaseLost || !a1.Estimated || a1.GPUMs < 28_000 || a1.GPUMs > 30_000 {
		t.Errorf("attempt 1 after reclaim = %+v, want lease_lost, estimated, ~29000ms", a1)
	}
	if st := state(t, s, g.ID); st.GPUMsTotal != a1.GPUMs {
		t.Errorf("gpu_ms_total = %d, want the estimate %d", st.GPUMsTotal, a1.GPUMs)
	}
	// The claim reports the estimate it closed, for the GPU-seconds metric.
	if job.LostGPUMs != a1.GPUMs || job.Waited != 0 {
		t.Errorf("reclaim LostGPUMs = %d, Waited = %s; want %d and 0 (a reclaim wasn't waiting in the queue)", job.LostGPUMs, job.Waited, a1.GPUMs)
	}

	// w1 comes back and reports success after 45s of real GPU time.
	err := s.Finish(ctx, Outcome{
		GenerationID: g.ID, WorkerID: "w1", Attempt: 1,
		Status: StatusSucceeded, Outcome: OutcomeSucceeded, GPUMs: 45_000, OutputKey: "outputs/stale.png",
	})
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale Finish err = %v, want ErrLeaseLost", err)
	}
	// It says only the difference was added, and that w2's claim had already
	// closed the attempt: metrics must not count this attempt a second time.
	var lost *LeaseLostError
	if !errors.As(err, &lost) || lost.Closed || lost.AddedGPUMs != 45_000-a1.GPUMs {
		t.Errorf("stale Finish = %+v, want Closed=false, AddedGPUMs=%d", lost, 45_000-a1.GPUMs)
	}
	st := state(t, s, g.ID)
	if st.Status != StatusRunning || deref(st.LeaseOwner) != "w2" {
		t.Errorf("stale worker changed the job: %+v", st)
	}
	if a := attemptRow(t, s, g.ID, 1); a.GPUMs != 45_000 || a.Estimated {
		t.Errorf("attempt 1 = %+v, want measured 45000ms replacing the estimate", a)
	}
	if st.GPUMsTotal != 45_000 {
		t.Errorf("gpu_ms_total = %d, want 45000 (estimate replaced, not added)", st.GPUMsTotal)
	}

	// w2 finishes normally.
	if err := s.Finish(ctx, Outcome{
		GenerationID: g.ID, WorkerID: "w2", Attempt: 2,
		Status: StatusSucceeded, Outcome: OutcomeSucceeded, GPUMs: 2_000, OutputKey: "outputs/" + g.ID + ".png",
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetGeneration(ctx, tn.ID, g.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusSucceeded || got.GPUMsTotal != 47_000 || got.WastedGPUMs != 45_000 {
		t.Errorf("final: status %s, total %d, wasted %d; want succeeded, 47000, 45000", got.Status, got.GPUMsTotal, got.WastedGPUMs)
	}
}

// The claim measures queue wait and age with Postgres's clock, for the
// wait and end-to-end histograms.
func TestClaimMeasuresWaitAndAge(t *testing.T) {
	s, tn := newTestStore(t)
	g := create(t, s, tn.ID, "k1")
	exec(t, s, `UPDATE generations SET created_at = now() - interval '8 seconds',
	                                   queued_at  = now() - interval '5 seconds' WHERE id = $1`, g.ID)

	job := claim(t, s, g.ID, "w1", ClaimRun)
	near := func(got, want time.Duration) bool { return got >= want && got < want+time.Second }
	if !near(job.Waited, 5*time.Second) || !near(job.Age, 8*time.Second) || job.LostGPUMs != 0 {
		t.Errorf("Waited = %s, Age = %s, LostGPUMs = %d; want ~5s, ~8s, 0", job.Waited, job.Age, job.LostGPUMs)
	}
	if job.Model == "" || job.Lane == "" {
		t.Errorf("claimed job has no model or lane: %+v", job)
	}
}

// Outbox lag is the age of the oldest due row; rows due later don't count.
func TestOutboxLag(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	exec(t, s, `DELETE FROM outbox`)
	if lag, err := s.OutboxLag(ctx); err != nil || lag != 0 {
		t.Fatalf("empty outbox lag = (%s, %v), want 0", lag, err)
	}

	g := create(t, s, tn.ID, "k1") // creates its outbox row
	exec(t, s, `UPDATE outbox SET available_at = now() - interval '3 seconds' WHERE generation_id = $1`, g.ID)
	later := create(t, s, tn.ID, "k2")
	exec(t, s, `UPDATE outbox SET available_at = now() + interval '1 hour' WHERE generation_id = $1`, later.ID)

	lag, err := s.OutboxLag(ctx)
	if err != nil || lag < 3*time.Second || lag > 4*time.Second {
		t.Errorf("lag = (%s, %v), want ~3s", lag, err)
	}
}

// TestPoisonJob: a job whose worker dies on every attempt ends failed after
// max_attempts instead of being reclaimed forever.
func TestPoisonJob(t *testing.T) {
	s, tn := newTestStore(t)
	g := create(t, s, tn.ID, "k1")

	for i := 1; i <= 4; i++ {
		claim(t, s, g.ID, "w", ClaimRun)
		expireLease(t, s, g.ID, 5*time.Second) // the worker "dies"
	}
	claim(t, s, g.ID, "w", ClaimFailed)

	st := state(t, s, g.ID)
	if st.Status != StatusFailed || st.Attempts != 4 || deref(st.LastError) != "attempts exhausted (lease lost)" {
		t.Errorf("poison job = %+v", st)
	}
	for i := 1; i <= 4; i++ {
		if a := attemptRow(t, s, g.ID, i); deref(a.Outcome) != OutcomeLeaseLost {
			t.Errorf("attempt %d outcome = %s, want lease_lost", i, deref(a.Outcome))
		}
	}
}

func TestCancelRequested(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()

	// A live worker learns about the cancel through its heartbeat.
	g := create(t, s, tn.ID, "live")
	claim(t, s, g.ID, "w1", ClaimRun)
	exec(t, s, `UPDATE generations SET cancel_requested = true WHERE id = $1`, g.ID)
	if cancel, err := s.Heartbeat(ctx, g.ID, "w1", ttl); err != nil || !cancel {
		t.Errorf("Heartbeat = (%v, %v), want (true, nil)", cancel, err)
	}

	// A dead worker's cancel-requested job is cancelled at the next claim.
	g2 := create(t, s, tn.ID, "dead")
	claim(t, s, g2.ID, "w1", ClaimRun)
	exec(t, s, `UPDATE generations SET cancel_requested = true WHERE id = $1`, g2.ID)
	expireLease(t, s, g2.ID, 5*time.Second)
	claim(t, s, g2.ID, "w2", ClaimCancelled)
	if st := state(t, s, g2.ID); st.Status != StatusCancelled {
		t.Errorf("status = %s, want cancelled", st.Status)
	}
	if a := attemptRow(t, s, g2.ID, 1); deref(a.Outcome) != OutcomeLeaseLost {
		t.Errorf("attempt outcome = %s, want lease_lost", deref(a.Outcome))
	}
}

// TestRetryThroughOutbox: a transient failure schedules a delayed outbox row;
// the relay only publishes it once it's due, and that re-queues the job.
func TestRetryThroughOutbox(t *testing.T) {
	s, tn := newTestStore(t)
	ctx := context.Background()
	g := create(t, s, tn.ID, "k1")
	exec(t, s, `DELETE FROM outbox WHERE generation_id = $1`, g.ID) // as if the relay published it

	claim(t, s, g.ID, "w1", ClaimRun)
	if err := s.Finish(ctx, Outcome{
		GenerationID: g.ID, WorkerID: "w1", Attempt: 1,
		Status: StatusRetryScheduled, Outcome: OutcomeTransientError, Error: "GPU out of memory",
		GPUMs: 700, RetryAfter: time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	st := state(t, s, g.ID)
	if st.Status != StatusRetryScheduled || deref(st.LastError) != "GPU out of memory" || st.LeaseOwner != nil {
		t.Errorf("after transient failure: %+v", st)
	}

	publishedOurs := func() bool {
		found := false
		if _, err := s.RelayOutbox(ctx, 100, func(_ context.Context, r OutboxRow) error {
			found = found || r.GenerationID == g.ID
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return found
	}
	if publishedOurs() {
		t.Fatal("retry published before its available_at")
	}

	exec(t, s, `UPDATE outbox SET available_at = now() WHERE generation_id = $1`, g.ID) // fast-forward an hour
	if !publishedOurs() {
		t.Fatal("due retry not published")
	}
	if st := state(t, s, g.ID); st.Status != StatusQueued {
		t.Errorf("status after publish = %s, want queued", st.Status)
	}
	if n := outboxRows(t, s, g.ID); n != 0 {
		t.Errorf("outbox rows after publish = %d, want 0", n)
	}
	if job := claim(t, s, g.ID, "w2", ClaimRun); job.Attempt != 2 {
		t.Errorf("retry attempt = %d, want 2", job.Attempt)
	}
}
