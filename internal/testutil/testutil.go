// Package testutil connects integration tests to the test database and Redis
// DB that `make test` provides (TEST_DATABASE_URL, TEST_REDIS_URL). Tests that
// use it are skipped when those variables are unset, so a plain `go test ./...`
// runs only the unit tests. With CI set they fail instead: a CI run that
// silently skipped them would report green without testing anything.
package testutil

import (
	"context"
	"crypto/sha256"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hash1khn/genqueue/internal/queue"
	"github.com/hash1khn/genqueue/internal/store"
)

// Postgres returns a Store and a raw pool (for assertions and setup the Store
// doesn't expose), both on the test database.
func Postgres(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		skipOrFail(t, "TEST_DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_URL: %v", err)
	}
	// Tests delete rows. Refuse anything that isn't clearly a test database.
	if !strings.HasSuffix(cfg.ConnConfig.Database, "_test") {
		t.Fatalf("TEST_DATABASE_URL points at %q; refusing to run against a database not named *_test", cfg.ConnConfig.Database)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = "genqueue"

	ctx := context.Background()
	s, err := store.New(ctx, url, "genqueue")
	if err != nil {
		t.Fatalf("connect store: %v", err)
	}
	t.Cleanup(s.Close)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return s, pool
}

// Tenant creates a throwaway tenant and deletes it, with all its jobs, when
// the test ends.
func Tenant(t *testing.T, pool *pgxpool.Pool, tier string) store.Tenant {
	t.Helper()
	ctx := context.Background()
	name := "test-" + uuid.NewString()
	hash := sha256.Sum256([]byte(name))
	var tn store.Tenant
	err := pool.QueryRow(ctx, `
		INSERT INTO tenants (name, tier, api_key_hash) VALUES ($1, $2, $3)
		RETURNING id, name, tier, rate_limit_per_min, max_in_flight`, name, tier, hash[:],
	).Scan(&tn.ID, &tn.Name, &tn.Tier, &tn.RateLimitPerMin, &tn.MaxInFlight)
	if err != nil {
		t.Fatalf("create test tenant: %v", err)
	}
	t.Cleanup(func() {
		for _, q := range []string{ // children first, because of the foreign keys
			`DELETE FROM outbox WHERE generation_id IN (SELECT id FROM generations WHERE tenant_id = $1)`,
			`DELETE FROM generation_attempts WHERE generation_id IN (SELECT id FROM generations WHERE tenant_id = $1)`,
			`DELETE FROM generations WHERE tenant_id = $1`,
			`DELETE FROM tenants WHERE id = $1`,
		} {
			if _, err := pool.Exec(ctx, q, tn.ID); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})
	return tn
}

// Redis returns a client on the test Redis DB with the genqueue streams
// deleted, and deletes them again when the test ends.
func Redis(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		skipOrFail(t, "TEST_REDIS_URL")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatalf("parse TEST_REDIS_URL: %v", err)
	}
	// DB 0 is where development data lives. Tests delete keys, so refuse it.
	if opts.DB == 0 {
		t.Fatalf("TEST_REDIS_URL uses Redis DB 0; use a separate DB, e.g. redis://localhost:6379/1")
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() })

	clear := func() {
		if err := rdb.Del(context.Background(), queue.StreamHigh, queue.StreamLow, queue.StreamDead).Err(); err != nil {
			t.Errorf("clear streams: %v", err)
		}
	}
	clear()
	t.Cleanup(clear)
	return rdb
}

func skipOrFail(t *testing.T, env string) {
	t.Helper()
	msg := env + " not set; run integration tests with `make test`"
	if os.Getenv("CI") != "" {
		t.Fatal(msg)
	}
	t.Skip(msg)
}
