package store

import (
	"context"
	"testing"
	"time"
)

// Only queued, retry_scheduled and running jobs hold a slot.
func TestInFlightCounts(t *testing.T) {
	s, tn := newTestStore(t)
	_, other := newTestStore(t)
	ctx := context.Background()

	create(t, s, tn.ID, "queued")
	running := create(t, s, tn.ID, "running")
	claim(t, s, running.ID, "w1", ClaimRun)
	retry := create(t, s, tn.ID, "retry")
	j := claim(t, s, retry.ID, "w1", ClaimRun)
	if err := s.Finish(ctx, Outcome{GenerationID: retry.ID, WorkerID: "w1", Attempt: j.Attempt,
		Status: StatusRetryScheduled, Outcome: OutcomeTransientError, RetryAfter: time.Hour}); err != nil {
		t.Fatal(err)
	}
	done := create(t, s, tn.ID, "done")
	j = claim(t, s, done.ID, "w1", ClaimRun)
	if err := s.Finish(ctx, Outcome{GenerationID: done.ID, WorkerID: "w1", Attempt: j.Attempt,
		Status: StatusSucceeded, Outcome: OutcomeSucceeded}); err != nil {
		t.Fatal(err)
	}
	cancelJob(t, s, tn.ID, create(t, s, tn.ID, "cancelled").ID, CancelledNow)
	create(t, s, other.ID, "someone else's")

	if n, err := s.CountInFlight(ctx, tn.ID); err != nil || n != 3 {
		t.Errorf("CountInFlight = (%d, %v), want 3", n, err)
	}
	counts, err := s.InFlightCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts[tn.ID] != 3 || counts[other.ID] != 1 {
		t.Errorf("InFlightCounts: ours %d, other %d; want 3 and 1", counts[tn.ID], counts[other.ID])
	}
}
