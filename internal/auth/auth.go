// Package auth turns API keys into tenants. It knows nothing about HTTP; the
// api package uses it from a middleware.
package auth

import (
	"context"
	"crypto/sha256"
	"strings"
	"sync"
	"time"

	"github.com/hash1khn/genqueue/internal/store"
)

// HashKey returns sha256(key). Only hashes are stored, so a database leak
// doesn't leak usable API keys.
func HashKey(key string) []byte {
	sum := sha256.Sum256([]byte(key)) // returns a [32]byte array
	return sum[:]                     // slice it to get a []byte
}

// BearerToken extracts the token from an "Authorization: Bearer <token>" header value.
func BearerToken(header string) (string, bool) {
	scheme, token, found := strings.Cut(header, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") { // the scheme is case-insensitive per RFC 7235
		return "", false
	}
	token = strings.TrimSpace(token)
	return token, token != ""
}

// Lookup finds a tenant by key hash, returning store.ErrNotFound for unknown keys.
// (*store.Store).TenantByKeyHash matches this signature.
type Lookup func(ctx context.Context, keyHash []byte) (store.Tenant, error)

type cacheEntry struct {
	tenant  store.Tenant
	expires time.Time
}

// Authenticator resolves API keys to tenants, caching hits in memory so most
// requests don't touch Postgres.
type Authenticator struct {
	lookup Lookup
	ttl    time.Duration
	now    func() time.Time // a field instead of calling time.Now directly, so tests can control time

	mu    sync.RWMutex
	cache map[string]cacheEntry // keyed by string(hash)
}

// New returns an Authenticator that caches each tenant for ttl.
func New(lookup Lookup, ttl time.Duration) *Authenticator {
	return &Authenticator{
		lookup: lookup,
		ttl:    ttl,
		now:    time.Now,
		cache:  make(map[string]cacheEntry),
	}
}

// Tenant returns the tenant that owns key, or store.ErrNotFound.
//
// Unknown keys are not cached: a tenant created a moment ago works immediately,
// and garbage keys can't fill the cache. (Rate limiting, in M3, protects
// Postgres from floods of bad keys.)
func (a *Authenticator) Tenant(ctx context.Context, key string) (store.Tenant, error) {
	hash := string(HashKey(key))

	// Fast path: a read lock lets many requests check the cache at the same time.
	a.mu.RLock()
	entry, ok := a.cache[hash]
	a.mu.RUnlock()
	if ok && a.now().Before(entry.expires) {
		return entry.tenant, nil
	}

	tenant, err := a.lookup(ctx, []byte(hash))
	if err != nil {
		return store.Tenant{}, err
	}

	// Writing needs the exclusive lock.
	a.mu.Lock()
	a.cache[hash] = cacheEntry{tenant: tenant, expires: a.now().Add(a.ttl)}
	a.mu.Unlock()
	return tenant, nil
}

type tenantKey struct{} // unexported type: no other package can collide with this context key

// WithTenant returns a copy of ctx carrying tenant.
func WithTenant(ctx context.Context, tenant store.Tenant) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenant)
}

// TenantFrom returns the tenant stored in ctx by WithTenant.
func TenantFrom(ctx context.Context) (store.Tenant, bool) {
	t, ok := ctx.Value(tenantKey{}).(store.Tenant) // type assertion: "is this value a store.Tenant?"
	return t, ok
}
