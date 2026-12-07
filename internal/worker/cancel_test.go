package worker

import (
	"context"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/store"
)

// cancel does what DELETE /v1/generations/{id} does: the Postgres cancel, then
// (if publish) the gen:cancel signal.
func (e *env) cancel(t *testing.T, id string, publish bool) store.CancelResult {
	t.Helper()
	ctx := context.Background()
	res, err := e.s.Cancel(ctx, e.tn.ID, id, 30*time.Second)
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if publish && res == store.CancelRequested {
		if err := e.q.PublishCancel(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	return res
}

// startRunning submits a video job the provider would take 20s on, and waits
// until the provider is working on it.
func (e *env) startRunning(t *testing.T, cfg Config) (string, *fakeProvider) {
	t.Helper()
	prov := &fakeProvider{delay: 20 * time.Second}
	e.startPool(t, cfg, prov, &memUploader{})
	id := e.submit(t, "mock-video-5s", "cancel-me")
	waitFor(t, 5*time.Second, "the provider to start", func() bool { return prov.callsFor(id) == 1 })
	return id, prov
}

func (e *env) assertCancelled(t *testing.T, id string) {
	t.Helper()
	as := e.attempts(t, id)
	if len(as) != 1 || str(as[0].Outcome) != store.OutcomeCancelled || as[0].GPUMs <= 0 || as[0].Estimated {
		t.Errorf("attempts = %+v, want one cancelled attempt with measured GPU time", as)
	}
	if j := e.job(t, id); j.LeaseOwner != nil || j.GPUMsTotal != as[0].GPUMs {
		t.Errorf("job = %+v, want lease cleared and the attempt's GPU time counted", j)
	}
	waitFor(t, 2*time.Second, "the message to be acked", func() bool { return e.pending(t) == 0 })
}

// M3 "done when": cancelling a running video job stops it within 1s. The lease
// is the real 30s, so the heartbeat only checks every 10s: the gen:cancel
// signal is the only thing that can stop the job in time.
func TestCancelStopsRunningJobWithinASecond(t *testing.T) {
	e := newEnv(t)
	cfg := fastConfig("w1")
	cfg.LeaseTTL = 30 * time.Second
	cfg.AutoclaimMinIdle = time.Minute
	id, _ := e.startRunning(t, cfg)

	start := time.Now()
	if res := e.cancel(t, id, true); res != store.CancelRequested {
		t.Fatalf("Cancel = %v, want requested", res)
	}
	e.waitStatus(t, id, store.StatusCancelled, 3*time.Second)
	if took := time.Since(start); took > time.Second {
		t.Errorf("the job took %s to stop after the cancel, want under 1s", took.Round(time.Millisecond))
	}
	e.assertCancelled(t, id)
}

// Pub/Sub drops messages while a subscriber is disconnected. Without the
// signal, the heartbeat finds cancel_requested and stops the job anyway.
func TestCancelWithoutSignalIsCaughtByHeartbeat(t *testing.T) {
	e := newEnv(t)
	id, _ := e.startRunning(t, fastConfig("w1")) // heartbeat every 100ms

	if res := e.cancel(t, id, false); res != store.CancelRequested {
		t.Fatalf("Cancel = %v, want requested", res)
	}
	e.waitStatus(t, id, store.StatusCancelled, 2*time.Second)
	e.assertCancelled(t, id)
}

// A job cancelled while it waits in the stream is never run: the worker finds
// it cancelled at claim time and just acks the message.
func TestCancelledQueuedJobNeverRuns(t *testing.T) {
	e := newEnv(t)
	id := e.submit(t, "mock-image-fast", "never-runs") // published to the stream
	if res := e.cancel(t, id, true); res != store.CancelledNow {
		t.Fatalf("Cancel = %v, want cancelled now", res)
	}

	prov := &fakeProvider{}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})
	waitFor(t, 2*time.Second, "the message to be acked", func() bool { return e.pending(t) == 0 && e.streamLen(t) == 0 })
	if n := prov.callsFor(id); n != 0 {
		t.Errorf("provider called %d times for a cancelled job", n)
	}
	if as := e.attempts(t, id); len(as) != 0 {
		t.Errorf("attempts = %+v, want none", as)
	}
}

func (e *env) streamLen(t *testing.T) int64 {
	t.Helper()
	n, err := e.rdb.XLen(context.Background(), "gen:q:high").Result()
	if err != nil {
		t.Fatal(err)
	}
	return n
}
