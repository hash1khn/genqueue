package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Tier values match the tenant_tier enum in the database.
const (
	TierFree = "free"
	TierPro  = "pro"
)

// Tenant is an API customer. Every request is made on behalf of one.
type Tenant struct {
	ID              string
	Name            string
	Tier            string
	RateLimitPerMin int
	MaxInFlight     int
}

// TenantByKeyHash finds the tenant whose API key hashes to keyHash.
// It returns ErrNotFound if no tenant has that key.
func (s *Store) TenantByKeyHash(ctx context.Context, keyHash []byte) (Tenant, error) {
	var t Tenant
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, tier, rate_limit_per_min, max_in_flight
		  FROM tenants
		 WHERE api_key_hash = $1`, keyHash,
	).Scan(&t.ID, &t.Name, &t.Tier, &t.RateLimitPerMin, &t.MaxInFlight)

	if errors.Is(err, pgx.ErrNoRows) {
		return Tenant{}, ErrNotFound
	}
	if err != nil {
		return Tenant{}, fmt.Errorf("query tenant: %w", err)
	}
	return t, nil
}
