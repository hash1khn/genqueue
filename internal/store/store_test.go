package store

// Integration tests: these run real SQL against the genqueue_test database that
// `make test` creates and migrates. They're skipped when TEST_DATABASE_URL isn't
// set, so `go test ./...` still works on a machine without the stack.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// newTestStore connects to TEST_DATABASE_URL and creates a throwaway tenant, which
// is deleted (with its jobs) when the test ends. A fresh tenant per test means
// tests never see each other's rows.
func newTestStore(t *testing.T) (*Store, Tenant) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		// Same rule as testutil (which this package can't import: it imports store).
		const msg = "TEST_DATABASE_URL not set; run integration tests with `make test`"
		if os.Getenv("CI") != "" {
			t.Fatal(msg)
		}
		t.Skip(msg)
	}
	// Tests delete rows. Refuse anything that isn't clearly a test database.
	if !strings.Contains(url, "_test") {
		t.Fatalf("TEST_DATABASE_URL must name a *_test database")
	}

	ctx := context.Background()
	s, err := New(ctx, url, "genqueue")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(s.Close)

	name := "test-" + uuid.NewString()
	hash := sha256.Sum256([]byte(name))
	var tenant Tenant
	err = s.pool.QueryRow(ctx, `
		INSERT INTO tenants (name, tier, api_key_hash) VALUES ($1, 'pro', $2)
		RETURNING id, name, tier, rate_limit_per_min, max_in_flight`, name, hash[:],
	).Scan(&tenant.ID, &tenant.Name, &tenant.Tier, &tenant.RateLimitPerMin, &tenant.MaxInFlight)
	if err != nil {
		t.Fatalf("create test tenant: %v", err)
	}

	t.Cleanup(func() {
		// Children first, because of the foreign keys.
		for _, q := range []string{
			`DELETE FROM outbox WHERE generation_id IN (SELECT id FROM generations WHERE tenant_id = $1)`,
			`DELETE FROM generation_attempts WHERE generation_id IN (SELECT id FROM generations WHERE tenant_id = $1)`,
			`DELETE FROM generations WHERE tenant_id = $1`,
			`DELETE FROM tenants WHERE id = $1`,
		} {
			if _, err := s.pool.Exec(ctx, q, tenant.ID); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})
	return s, tenant
}

func newGen(tenantID, key string) NewGeneration {
	return NewGeneration{
		TenantID: tenantID, IdempotencyKey: key, RequestHash: []byte{1, 2, 3},
		Model: "mock-image-fast", Prompt: "a lighthouse", Params: []byte(`{"width":1024,"height":1024}`),
		Lane: "high",
	}
}

func TestSeedTenantLookup(t *testing.T) {
	s, _ := newTestStore(t)
	hash, _ := hex.DecodeString("b226e9b19742972c6aaa16bd31aac3f27523c78215a8e6ff2d0e79c0886d7346") // sha256("gq_demo_pro")

	tenant, err := s.TenantByKeyHash(context.Background(), hash)
	if err != nil {
		t.Fatalf("TenantByKeyHash(demo-pro): %v", err)
	}
	if tenant.Name != "demo-pro" || tenant.Tier != TierPro {
		t.Errorf("got %+v, want demo-pro/pro", tenant)
	}

	if _, err := s.TenantByKeyHash(context.Background(), []byte("nope")); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown key: err = %v, want ErrNotFound", err)
	}
}

func TestCreateGenerationWritesOutbox(t *testing.T) {
	s, tenant := newTestStore(t)
	ctx := context.Background()

	g, created, err := s.CreateGeneration(ctx, newGen(tenant.ID, "k1"))
	if err != nil || !created {
		t.Fatalf("CreateGeneration = (created %v, err %v)", created, err)
	}
	if g.Status != "queued" || g.Attempts != 0 || g.MaxAttempts != 4 {
		t.Errorf("unexpected defaults: %+v", g)
	}

	var outboxRows int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE generation_id = $1`, g.ID).Scan(&outboxRows); err != nil {
		t.Fatal(err)
	}
	if outboxRows != 1 {
		t.Errorf("outbox rows = %d, want 1", outboxRows)
	}
}

// TestCreateGenerationRace is the M1 "done when" test: 20 identical requests
// at the same moment must produce exactly one job and one outbox row.
func TestCreateGenerationRace(t *testing.T) {
	s, tenant := newTestStore(t)
	ctx := context.Background()

	const n = 20
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		ids     = make(map[string]bool)
		created int
		start   = make(chan struct{}) // closed to release all goroutines at once
	)
	for range n {
		wg.Go(func() {
			<-start
			g, wasCreated, err := s.CreateGeneration(ctx, newGen(tenant.ID, "same-key"))
			if err != nil {
				t.Errorf("CreateGeneration: %v", err) // t.Errorf is safe from goroutines; t.Fatal is not
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[g.ID] = true
			if wasCreated {
				created++
			}
		})
	}
	close(start)
	wg.Wait()

	if created != 1 {
		t.Errorf("created = %d, want exactly 1", created)
	}
	if len(ids) != 1 {
		t.Errorf("distinct job IDs returned = %d, want 1 (everyone should get the winner)", len(ids))
	}

	var jobs, outboxRows int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM generations WHERE tenant_id = $1`, tenant.ID).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox WHERE generation_id IN (SELECT id FROM generations WHERE tenant_id = $1)`, tenant.ID,
	).Scan(&outboxRows); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || outboxRows != 1 {
		t.Errorf("rows in database: generations = %d, outbox = %d; want 1 and 1", jobs, outboxRows)
	}
}

func TestGetGenerationTenantScopedAndWaste(t *testing.T) {
	s, tenant := newTestStore(t)
	_, other := newTestStore(t)
	ctx := context.Background()

	g, _, err := s.CreateGeneration(ctx, newGen(tenant.ID, "k1"))
	if err != nil {
		t.Fatal(err)
	}

	// Two attempts: one failed (wasted), one succeeded. Only the failed one counts as waste.
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO generation_attempts (generation_id, attempt, worker_id, started_at, outcome, gpu_ms)
		VALUES ($1, 1, 'w1', now(), 'transient_error', 1100),
		       ($1, 2, 'w1', now(), 'succeeded',       2300)`, g.ID); err != nil {
		t.Fatal(err)
	}

	got, err := s.GetGeneration(ctx, tenant.ID, g.ID)
	if err != nil {
		t.Fatalf("GetGeneration(owner): %v", err)
	}
	if got.WastedGPUMs != 1100 {
		t.Errorf("WastedGPUMs = %d, want 1100", got.WastedGPUMs)
	}

	if _, err := s.GetGeneration(ctx, other.ID, g.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetGeneration(other tenant): err = %v, want ErrNotFound", err)
	}
}
