package admission_test

import (
	"context"
	"testing"

	"github.com/hash1khn/genqueue/internal/admission"
)

func TestResync(t *testing.T) {
	a, rdb := newAdmission(t)
	ctx := context.Background()
	high, stale, right, missing := newTenant(t, rdb), newTenant(t, rdb), newTenant(t, rdb), newTenant(t, rdb)

	set := func(tenant string, n int) {
		if err := rdb.Set(ctx, admission.InFlightKey(tenant), n, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	set(high, 7)  // an API crashed after taking slots: Postgres says 2
	set(stale, 3) // its jobs finished but the releases were lost: Postgres says 0
	set(right, 4) // correct
	// missing: no counter, but Postgres says 1 (Redis lost the write)

	drifts, err := a.Resync(ctx, map[string]int{high: 2, right: 4, missing: 1})
	if err != nil {
		t.Fatal(err)
	}

	for tenant, want := range map[string]int{high: 2, stale: 0, right: 4, missing: 1} {
		if n := inflight(t, rdb, tenant); n != want {
			t.Errorf("counter = %d, want %d", n, want)
		}
	}
	if n, _ := rdb.Exists(ctx, admission.InFlightKey(stale)).Result(); n != 0 {
		t.Error("a tenant with nothing in flight kept its key; it should be deleted")
	}

	got := map[string]admission.Drift{}
	for _, d := range drifts {
		got[d.TenantID] = d
	}
	want := map[string]admission.Drift{
		high:    {TenantID: high, Was: 7, Now: 2},
		stale:   {TenantID: stale, Was: 3, Now: 0},
		missing: {TenantID: missing, Was: 0, Now: 1},
	}
	for id, w := range want {
		if got[id] != w {
			t.Errorf("drift for %s = %+v, want %+v", id, got[id], w)
		}
	}
	if _, ok := got[right]; ok {
		t.Error("a correct counter was reported as drifted")
	}

	// A second resync with nothing changed finds nothing.
	again, err := a.Resync(ctx, map[string]int{high: 2, right: 4, missing: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range again {
		if _, ours := want[d.TenantID]; ours || d.TenantID == right {
			t.Errorf("second resync reported %+v", d)
		}
	}
}
