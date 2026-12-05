package auth

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/hash1khn/genqueue/internal/store"
)

func TestHashKeyMatchesSeed(t *testing.T) {
	// The seed migration stores sha256('gq_demo_pro') computed by Postgres.
	// This pins the Go side to the same bytes (value from `printf gq_demo_pro | shasum -a 256`).
	const want = "b226e9b19742972c6aaa16bd31aac3f27523c78215a8e6ff2d0e79c0886d7346"
	if got := hex.EncodeToString(HashKey("gq_demo_pro")); got != want {
		t.Errorf("HashKey(gq_demo_pro) = %s, want %s", got, want)
	}
}

func TestBearerToken(t *testing.T) {
	tests := []struct {
		header    string
		wantToken string
		wantOK    bool
	}{
		{"Bearer gq_demo_pro", "gq_demo_pro", true},
		{"bearer gq_demo_pro", "gq_demo_pro", true}, // scheme is case-insensitive
		{"Bearer   gq_demo_pro  ", "gq_demo_pro", true},
		{"", "", false},
		{"Bearer", "", false},
		{"Bearer ", "", false},
		{"Basic dXNlcjpwYXNz", "", false},
		{"gq_demo_pro", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.header, func(t *testing.T) {
			token, ok := BearerToken(tt.header)
			if token != tt.wantToken || ok != tt.wantOK {
				t.Errorf("BearerToken(%q) = (%q, %v), want (%q, %v)", tt.header, token, ok, tt.wantToken, tt.wantOK)
			}
		})
	}
}

func TestAuthenticatorCaches(t *testing.T) {
	calls := 0
	lookup := func(ctx context.Context, keyHash []byte) (store.Tenant, error) {
		calls++
		if string(keyHash) == string(HashKey("good")) {
			return store.Tenant{ID: "t1", Tier: store.TierPro}, nil
		}
		return store.Tenant{}, store.ErrNotFound
	}

	a := New(lookup, time.Minute)
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return now } // a fake clock we move by hand

	ctx := context.Background()
	mustTenant := func() {
		t.Helper()
		if tenant, err := a.Tenant(ctx, "good"); err != nil || tenant.ID != "t1" {
			t.Fatalf("Tenant(good) = (%v, %v)", tenant, err)
		}
	}

	mustTenant()
	mustTenant()
	if calls != 1 {
		t.Errorf("after 2 calls within TTL, lookups = %d, want 1 (second should be cached)", calls)
	}

	now = now.Add(61 * time.Second) // past the TTL
	mustTenant()
	if calls != 2 {
		t.Errorf("after TTL expiry, lookups = %d, want 2", calls)
	}

	for range 2 {
		if _, err := a.Tenant(ctx, "bad"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("Tenant(bad) error = %v, want ErrNotFound", err)
		}
	}
	if calls != 4 {
		t.Errorf("unknown keys should not be cached: lookups = %d, want 4", calls)
	}
}
