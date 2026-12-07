package admission_test

import (
	"context"
	"testing"

	"github.com/hash1khn/genqueue/internal/admission"
)

// counted is a Postgres count that returns counts.
func counted(counts map[string]int) func(context.Context) (map[string]int, error) {
	return func(context.Context) (map[string]int, error) { return counts, nil }
}

// Slots taken and released while Postgres is being counted aren't undone.
// The priority load test caught the release case: the count saw a job still
// running, the job finished and released its slot, and the resync then wrote
// the old count back, leaving the tenant one slot short for 30s with nothing
// left to release it.
func TestResyncKeepsChangesMadeWhileCounting(t *testing.T) {
	a, rdb := newAdmission(t)
	ctx := context.Background()
	released, admitted, drifted, racing := newTenant(t, rdb), newTenant(t, rdb), newTenant(t, rdb), newTenant(t, rdb)
	for tenant, n := range map[string]int{released: 2, admitted: 1, drifted: 5, racing: 5} {
		if err := rdb.Set(ctx, admission.InFlightKey(tenant), n, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}

	drifts, err := a.Resync(ctx, func(ctx context.Context) (map[string]int, error) {
		counts := map[string]int{
			released: 2, // both jobs were running when Postgres was counted...
			admitted: 1, // ...the new job wasn't committed yet...
			drifted:  3, // ...this tenant really is wrong...
			racing:   3, // ...and so is this one, but one of its 3 jobs is about to finish.
		}
		// ...then jobs finished and released their slots, and one was admitted.
		for _, tenant := range []string{released, racing} {
			if err := a.Release(ctx, tenant); err != nil {
				t.Error(err)
			}
		}
		if ok, err := a.Acquire(ctx, admitted, 10); err != nil || !ok {
			t.Errorf("acquire = (%v, %v)", ok, err)
		}
		return counts, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// racing changed after it was read, so it's left alone rather than set to
	// a count that still includes the job that just finished (3, one too high).
	for tenant, want := range map[string]int{released: 1, admitted: 2, drifted: 3, racing: 4} {
		if n := inflight(t, rdb, tenant); n != want {
			t.Errorf("counter = %d, want %d", n, want)
		}
	}
	if len(drifts) != 1 || drifts[0] != (admission.Drift{TenantID: drifted, Was: 5, Now: 3}) {
		t.Errorf("drifts = %+v; want only the drifted tenant's 5 → 3", drifts)
	}

	// The next resync, with nothing racing it, fixes racing.
	if _, err := a.Resync(ctx, counted(map[string]int{released: 1, admitted: 2, drifted: 3, racing: 2})); err != nil {
		t.Fatal(err)
	}
	if n := inflight(t, rdb, racing); n != 2 {
		t.Errorf("after a quiet resync, counter = %d, want 2", n)
	}
}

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

	drifts, err := a.Resync(ctx, counted(map[string]int{high: 2, right: 4, missing: 1}))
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
	again, err := a.Resync(ctx, counted(map[string]int{high: 2, right: 4, missing: 1}))
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range again {
		if _, ours := want[d.TenantID]; ours || d.TenantID == right {
			t.Errorf("second resync reported %+v", d)
		}
	}
}
