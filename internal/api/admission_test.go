package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/admission"
)

// fakeAdmitter keeps in-flight counts in memory and reports a fixed backlog.
type fakeAdmitter struct {
	mu       sync.Mutex
	inflight map[string]int
	releases int
	depth    map[string]int64 // lane → stream length
	down     bool             // every call fails, as if Redis were unreachable
}

var errRedisDown = errors.New("redis: connection refused")

func (f *fakeAdmitter) CheckBacklog(_ context.Context, lane string, maxDepth int64) (admission.Backlog, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return admission.Backlog{}, errRedisDown
	}
	d := f.depth[lane]
	if d < maxDepth {
		return admission.Backlog{Depth: d}, nil
	}
	return admission.Backlog{Full: true, Depth: d, Throughput: 10, RetryAfterS: admission.RetryAfter(d, 10)}, nil
}

func (f *fakeAdmitter) Acquire(_ context.Context, tenantID string, maxInFlight int) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return false, errRedisDown
	}
	if f.inflight == nil {
		f.inflight = map[string]int{}
	}
	if f.inflight[tenantID] >= maxInFlight {
		return false, nil
	}
	f.inflight[tenantID]++
	return true, nil
}

func (f *fakeAdmitter) Release(_ context.Context, tenantID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return errRedisDown
	}
	f.releases++
	f.inflight[tenantID]--
	return nil
}

func (f *fakeAdmitter) count(tenantID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inflight[tenantID]
}

func withAdmission(a Admitter, maxBacklog map[string]int64) func(*Deps) {
	return func(d *Deps) { d.Admission, d.MaxBacklog = a, maxBacklog }
}

func post(router http.Handler, apiKey, idemKey string) (int, string, string) {
	rec := do(router, http.MethodPost, "/v1/generations", apiKey, idemKey, validBody)
	code := ""
	if rec.Code >= 400 {
		var body errorBody
		_ = json.NewDecoder(rec.Body).Decode(&body)
		code = body.Error.Code
	}
	return rec.Code, code, rec.Header().Get("Retry-After")
}

// The pro test tenant has max_in_flight 3: the 4th job is refused, and a
// finished (here: cancelled) job frees its slot.
func TestTenantConcurrency(t *testing.T) {
	adm := &fakeAdmitter{}
	router, _ := testServer(t, withAdmission(adm, nil))

	var ids []string
	for i := range 3 {
		rec := do(router, http.MethodPost, "/v1/generations", "pro-key", uuid.NewString(), validBody)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("job %d: %d, want 202", i+1, rec.Code)
		}
		var c createResponse
		_ = json.NewDecoder(rec.Body).Decode(&c)
		ids = append(ids, c.ID)
	}
	status, code, retryAfter := post(router, "pro-key", "4th")
	if status != http.StatusTooManyRequests || code != codeTenantConcurrency || retryAfter != "5" {
		t.Fatalf("4th job: %d %s Retry-After=%q, want 429 tenant_concurrency with Retry-After 5", status, code, retryAfter)
	}

	// Cancelling a queued job finishes it at once and frees its slot.
	if rec := do(router, http.MethodDelete, "/v1/generations/"+ids[0], "pro-key", "", ""); rec.Code != http.StatusOK {
		t.Fatalf("cancel: %d", rec.Code)
	}
	if status, _, _ := post(router, "pro-key", "4th-again"); status != http.StatusAccepted {
		t.Errorf("after a cancel: %d, want 202", status)
	}
	// Another tenant's limit is its own.
	if status, _, _ := post(router, "free-key", "free-1"); status != http.StatusAccepted {
		t.Errorf("free tenant: %d, want 202", status)
	}
}

// Every way out of POST that doesn't create a job gives the slot back.
func TestSlotReturnedWhenNoJobIsCreated(t *testing.T) {
	t.Run("the insert fails", func(t *testing.T) {
		adm := &fakeAdmitter{}
		router, fs := testServer(t, withAdmission(adm, nil))
		fs.createErr = errors.New("postgres is down")
		if status, _, _ := post(router, "pro-key", "k"); status != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", status)
		}
		if n := adm.count("tenant-pro"); n != 0 {
			t.Errorf("in flight = %d after a failed insert, want 0", n)
		}
	})
	t.Run("a concurrent identical request won", func(t *testing.T) {
		adm := &fakeAdmitter{}
		router, fs := testServer(t, withAdmission(adm, nil))
		fs.loseRace = true
		if status, _, _ := post(router, "pro-key", "k"); status != http.StatusOK {
			t.Fatalf("status = %d, want 200 (the winner's job)", status)
		}
		if n := adm.count("tenant-pro"); n != 0 {
			t.Errorf("in flight = %d, want 0: the winner's request holds the job's slot", n)
		}
	})
}

// A replay holds no new slot and needs none: it is answered before admission.
func TestReplayNeedsNoSlot(t *testing.T) {
	adm := &fakeAdmitter{}
	router, _ := testServer(t, withAdmission(adm, nil))
	for range 3 {
		post(router, "free-key", "same") // max_in_flight 2 for the free tenant
	}
	if n := adm.count("tenant-free"); n != 1 {
		t.Errorf("in flight = %d after one job and two replays, want 1", n)
	}
}

func TestQueueFull(t *testing.T) {
	adm := &fakeAdmitter{depth: map[string]int64{"high": 500, "low": 10}}
	router, _ := testServer(t, withAdmission(adm, map[string]int64{"high": 500, "low": 100}))

	// Pro jobs go to the high lane, which is at its limit: 500 / 10 per second.
	status, code, retryAfter := post(router, "pro-key", "k1")
	if status != http.StatusTooManyRequests || code != codeQueueFull || retryAfter != "50" {
		t.Errorf("high lane: %d %s Retry-After=%q, want 429 queue_full with Retry-After 50", status, code, retryAfter)
	}
	if n := adm.count("tenant-pro"); n != 0 {
		t.Errorf("a queue_full rejection took a slot (%d)", n)
	}
	// Free jobs go to the low lane, which has room.
	if status, _, _ := post(router, "free-key", "k2"); status != http.StatusAccepted {
		t.Errorf("low lane: %d, want 202", status)
	}
}

// With Redis unreachable, the depth check is skipped and the tenant limit is
// counted in Postgres instead, so it still holds.
func TestAdmissionWithRedisDown(t *testing.T) {
	adm := &fakeAdmitter{down: true}
	router, _ := testServer(t, withAdmission(adm, map[string]int64{"high": 1}))

	for i := range 3 {
		if status, _, _ := post(router, "pro-key", uuid.NewString()); status != http.StatusAccepted {
			t.Fatalf("job %d: %d, want 202", i+1, status)
		}
	}
	if status, code, _ := post(router, "pro-key", "4th"); status != http.StatusTooManyRequests || code != codeTenantConcurrency {
		t.Errorf("4th job: %d %s, want 429 tenant_concurrency from the Postgres count", status, code)
	}
	if adm.releases != 0 {
		t.Errorf("%d releases with Redis down, want 0: no slot was taken in Redis", adm.releases)
	}
}
