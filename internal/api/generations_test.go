package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/auth"
	"github.com/hash1khn/genqueue/internal/events"
	"github.com/hash1khn/genqueue/internal/store"
)

// fakeStore is an in-memory GenerationStore. It lets the handler tests run in
// milliseconds without Postgres. The real SQL is tested in the store package.
type fakeStore struct {
	mu        sync.Mutex
	byID      map[string]store.Generation
	published []string                  // job IDs sent to PublishCancel
	events    map[string][]events.Event // job ID → events sent to Publish
	afterRead func(id string)           // if set, the next GetGeneration calls it once, after reading the row
	traceOf   map[string]string         // job ID → the traceparent it was created with

	createErr error // CreateGeneration fails with this
	loseRace  bool  // CreateGeneration acts as if a concurrent identical request inserted first
}

func newFakeStore() *fakeStore {
	return &fakeStore{byID: make(map[string]store.Generation), events: map[string][]events.Event{}, traceOf: map[string]string{}}
}

// Publish makes the fake the router's EventPublisher too.
func (f *fakeStore) Publish(_ context.Context, id string, e events.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events[id] = append(f.events[id], e)
	return nil
}

func (f *fakeStore) eventsOf(id string) []events.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.events[id]
}

func (f *fakeStore) GetByIdempotencyKey(_ context.Context, tenantID, key string) (store.Generation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, g := range f.byID {
		if g.TenantID == tenantID && g.IdempotencyKey == key {
			return g, nil
		}
	}
	return store.Generation{}, store.ErrNotFound
}

func (f *fakeStore) CreateGeneration(ctx context.Context, n store.NewGeneration) (store.Generation, bool, error) {
	if g, err := f.GetByIdempotencyKey(ctx, n.TenantID, n.IdempotencyKey); err == nil {
		return g, false, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return store.Generation{}, false, f.createErr
	}
	g := store.Generation{
		ID: uuid.NewString(), TenantID: n.TenantID, IdempotencyKey: n.IdempotencyKey,
		RequestHash: n.RequestHash, Model: n.Model, Prompt: n.Prompt, Params: n.Params,
		Lane: n.Lane, Status: "queued", MaxAttempts: 4,
	}
	f.byID[g.ID] = g
	f.traceOf[g.ID] = n.Traceparent
	return g, !f.loseRace, nil
}

func (f *fakeStore) CountInFlight(_ context.Context, tenantID string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, g := range f.byID {
		if g.TenantID == tenantID && (g.Status == store.StatusQueued || g.Status == store.StatusRetryScheduled || g.Status == store.StatusRunning) {
			n++
		}
	}
	return n, nil
}

func (f *fakeStore) GetGeneration(_ context.Context, tenantID, id string) (store.Generation, error) {
	f.mu.Lock()
	g, ok := f.byID[id]
	afterRead := f.afterRead
	f.afterRead = nil // one-shot
	f.mu.Unlock()
	if !ok || g.TenantID != tenantID {
		return store.Generation{}, store.ErrNotFound
	}
	if afterRead != nil {
		afterRead(id) // something happens to the job just after this read
	}
	return g, nil
}

// Cancel applies the cancel rules on status alone (the fake has no leases;
// the dead-worker case is tested against Postgres in the store package).
func (f *fakeStore) Cancel(_ context.Context, tenantID, id string, _ time.Duration) (store.CancelResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, ok := f.byID[id]
	if !ok || g.TenantID != tenantID {
		return 0, store.ErrNotFound
	}
	switch g.Status {
	case store.StatusQueued, store.StatusRetryScheduled:
		g.Status = store.StatusCancelled
		f.byID[id] = g
		return store.CancelledNow, nil
	case store.StatusRunning:
		return store.CancelRequested, nil
	default:
		return 0, store.ErrAlreadyTerminal
	}
}

// PublishCancel makes the fake the router's CancelPublisher too.
func (f *fakeStore) PublishCancel(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, id)
	return nil
}

func (f *fakeStore) setStatus(id, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.byID[id]
	g.Status = status
	f.byID[id] = g
}

// testServer builds the real router with the fake store and two known keys.
// opts can change the Deps first, e.g. to add a rate limiter.
func testServer(t *testing.T, opts ...func(*Deps)) (http.Handler, *fakeStore) {
	t.Helper()
	tenants := map[string]store.Tenant{
		string(auth.HashKey("pro-key")):  {ID: "tenant-pro", Tier: store.TierPro, RateLimitPerMin: 600, MaxInFlight: 3},
		string(auth.HashKey("free-key")): {ID: "tenant-free", Tier: store.TierFree, RateLimitPerMin: 60, MaxInFlight: 2},
	}
	lookup := func(_ context.Context, keyHash []byte) (store.Tenant, error) {
		if tenant, ok := tenants[string(keyHash)]; ok {
			return tenant, nil
		}
		return store.Tenant{}, store.ErrNotFound
	}
	fs := newFakeStore()
	d := Deps{
		Logger:      slog.New(slog.DiscardHandler),
		Auth:        auth.New(lookup, 0),
		Generations: fs,
		Cancels:     fs,
		Events:      fs,
	}
	for _, o := range opts {
		o(&d)
	}
	return NewRouter(d), fs
}

// do sends one request and returns the recorder.
func do(h http.Handler, method, path, apiKey, idemKey, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body errorBody
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode error body: %v (raw: %s)", err, rec.Body.String())
	}
	return body.Error.Code
}

const validBody = `{"model":"mock-image-fast","prompt":"a lighthouse at dusk"}`

func TestCreateValidation(t *testing.T) {
	router, _ := testServer(t)

	tests := []struct {
		name       string
		apiKey     string
		idemKey    string
		body       string
		wantStatus int
		wantCode   string
	}{
		{"no API key", "", "k", validBody, 401, codeUnauthorized},
		{"wrong API key", "nope", "k", validBody, 401, codeUnauthorized},
		{"missing Idempotency-Key", "pro-key", "", validBody, 400, codeInvalidRequest},
		{"Idempotency-Key too long", "pro-key", strings.Repeat("k", 256), validBody, 400, codeInvalidRequest},
		{"not JSON", "pro-key", "k", `{nope`, 400, codeInvalidRequest},
		{"unknown field", "pro-key", "k", `{"model":"mock-image-fast","prompt":"x","promt":"typo"}`, 400, codeInvalidRequest},
		{"two JSON objects", "pro-key", "k", validBody + validBody, 400, codeInvalidRequest},
		{"unknown model", "pro-key", "k", `{"model":"gpt-image","prompt":"x"}`, 400, codeInvalidRequest},
		{"empty prompt", "pro-key", "k", `{"model":"mock-image-fast","prompt":"   "}`, 400, codeInvalidRequest},
		{"prompt too long", "pro-key", "k", fmt.Sprintf(`{"model":"mock-image-fast","prompt":%q}`, strings.Repeat("a", 2001)), 400, codeInvalidRequest},
		{"width not a multiple of 64", "pro-key", "k", `{"model":"mock-image-fast","prompt":"x","params":{"width":1000}}`, 400, codeInvalidRequest},
		{"negative seed", "pro-key", "k", `{"model":"mock-image-fast","prompt":"x","params":{"seed":-1}}`, 400, codeInvalidRequest},
		{"body too large", "pro-key", "k", fmt.Sprintf(`{"model":"mock-image-fast","prompt":%q}`, strings.Repeat("a", 70_000)), 413, codeRequestTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := do(router, http.MethodPost, "/v1/generations", tt.apiKey, tt.idemKey, tt.body)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if code := errorCode(t, rec); code != tt.wantCode {
				t.Errorf("error code = %q, want %q", code, tt.wantCode)
			}
		})
	}
}

func TestCreateIdempotency(t *testing.T) {
	router, fs := testServer(t)

	// First request creates the job.
	first := do(router, http.MethodPost, "/v1/generations", "pro-key", "key-1", validBody)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first POST status = %d, want 202 (body: %s)", first.Code, first.Body.String())
	}
	var created createResponse
	if err := json.NewDecoder(first.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if created.Lane != laneHigh {
		t.Errorf("pro tenant lane = %q, want %q", created.Lane, laneHigh)
	}
	if loc := first.Header().Get("Location"); loc != "/v1/generations/"+created.ID {
		t.Errorf("Location = %q", loc)
	}

	// Same key, same request with different key order, whitespace and explicit
	// defaults: it's the same request, so it replays the original job.
	sameRequest := `{ "prompt": "a lighthouse at dusk", "model": "mock-image-fast",
	                  "params": {"height": 1024, "width": 1024} }`
	replay := do(router, http.MethodPost, "/v1/generations", "pro-key", "key-1", sameRequest)
	if replay.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200 (body: %s)", replay.Code, replay.Body.String())
	}
	var replayed createResponse
	if err := json.NewDecoder(replay.Body).Decode(&replayed); err != nil {
		t.Fatal(err)
	}
	if replayed.ID != created.ID {
		t.Errorf("replay returned job %s, want original %s", replayed.ID, created.ID)
	}

	// Same key, different request: rejected.
	conflict := do(router, http.MethodPost, "/v1/generations", "pro-key", "key-1",
		`{"model":"mock-image-fast","prompt":"a different prompt"}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want 409", conflict.Code)
	}
	if code := errorCode(t, conflict); code != codeIdempotencyKeyReused {
		t.Errorf("error code = %q, want %q", code, codeIdempotencyKeyReused)
	}

	// The same key from a different tenant is a different job.
	other := do(router, http.MethodPost, "/v1/generations", "free-key", "key-1", validBody)
	if other.Code != http.StatusAccepted {
		t.Fatalf("other tenant status = %d, want 202", other.Code)
	}

	if n := len(fs.byID); n != 2 {
		t.Errorf("jobs stored = %d, want 2", n)
	}
}

func TestGet(t *testing.T) {
	router, _ := testServer(t)

	rec := do(router, http.MethodPost, "/v1/generations", "pro-key", "key-1", validBody)
	var created createResponse
	if err := json.NewDecoder(rec.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name       string
		apiKey     string
		id         string
		wantStatus int
	}{
		{"own job", "pro-key", created.ID, http.StatusOK},
		{"another tenant's job is 404, not 403", "free-key", created.ID, http.StatusNotFound},
		{"unknown id", "pro-key", uuid.NewString(), http.StatusNotFound},
		{"not a uuid", "pro-key", "not-a-uuid", http.StatusNotFound},
		{"no API key", "", created.ID, http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := do(router, http.MethodGet, "/v1/generations/"+tt.id, tt.apiKey, "", "")
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tt.wantStatus, rec.Body.String())
			}
			if tt.wantStatus != http.StatusOK {
				return
			}
			var got generationResponse
			if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
				t.Fatal(err)
			}
			if got.ID != created.ID || got.Status != "queued" || got.Model != "mock-image-fast" {
				t.Errorf("got %+v", got)
			}
		})
	}
}
