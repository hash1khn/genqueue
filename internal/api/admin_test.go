package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/hash1khn/genqueue/internal/dlq"
)

type fakeReplayer struct {
	limits []int // the limit of every call
	err    error
}

func (f *fakeReplayer) Replay(_ context.Context, limit int) (dlq.Result, error) {
	f.limits = append(f.limits, limit)
	if f.err != nil {
		return dlq.Result{}, f.err
	}
	return dlq.Result{Replayed: []string{"job-1"}, Skipped: 1, Remaining: 7}, nil
}

func withAdmin(key string, r DLQReplayer) func(*Deps) {
	return func(d *Deps) { d.AdminKey, d.DLQ = key, r }
}

const adminKey = "test-admin-key"

func TestReplayDLQAuth(t *testing.T) {
	fr := &fakeReplayer{}
	router, _ := testServer(t, withAdmin(adminKey, fr))

	for name, key := range map[string]string{
		"no key":       "",
		"wrong key":    "not-the-admin-key",
		"a tenant key": "pro-key",
		"a prefix":     adminKey[:len(adminKey)-1],
	} {
		t.Run(name, func(t *testing.T) {
			rec := do(router, http.MethodPost, "/admin/dlq/replay", key, "", "")
			if rec.Code != http.StatusUnauthorized || errorCode(t, rec) != codeUnauthorized {
				t.Errorf("status = %d, want 401 unauthorized", rec.Code)
			}
		})
	}
	if len(fr.limits) != 0 {
		t.Errorf("replay ran %d times without the admin key", len(fr.limits))
	}

	// And the admin key is not a tenant key.
	if rec := do(router, http.MethodGet, "/v1/generations/x", adminKey, "", ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("admin key on /v1: status = %d, want 401", rec.Code)
	}
}

func TestReplayDLQ(t *testing.T) {
	fr := &fakeReplayer{}
	router, _ := testServer(t, withAdmin(adminKey, fr))

	rec := do(router, http.MethodPost, "/admin/dlq/replay", adminKey, "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", rec.Code, rec.Body)
	}
	var body dlq.Result
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Replayed) != 1 || body.Replayed[0] != "job-1" || body.Skipped != 1 || body.Remaining != 7 {
		t.Errorf("body = %+v", body)
	}

	if rec := do(router, http.MethodPost, "/admin/dlq/replay?limit=5", adminKey, "", ""); rec.Code != http.StatusOK {
		t.Errorf("limit=5: status = %d", rec.Code)
	}
	if want := []int{defaultReplayLimit, 5}; len(fr.limits) != 2 || fr.limits[0] != want[0] || fr.limits[1] != want[1] {
		t.Errorf("limits passed = %v, want %v", fr.limits, want)
	}

	for _, bad := range []string{"0", "-1", "abc", "1001"} {
		rec := do(router, http.MethodPost, "/admin/dlq/replay?limit="+bad, adminKey, "", "")
		if rec.Code != http.StatusBadRequest || errorCode(t, rec) != codeInvalidRequest {
			t.Errorf("limit=%s: status = %d, want 400", bad, rec.Code)
		}
	}
	if len(fr.limits) != 2 {
		t.Errorf("a bad limit still ran a replay")
	}

	fr.err = errors.New("redis down")
	if rec := do(router, http.MethodPost, "/admin/dlq/replay", adminKey, "", ""); rec.Code != http.StatusInternalServerError {
		t.Errorf("failing replay: status = %d, want 500", rec.Code)
	}
}

// With no ADMIN_API_KEY there's no admin endpoint at all, rather than one
// that an empty key opens.
func TestAdminOffWithoutKey(t *testing.T) {
	fr := &fakeReplayer{}
	router, _ := testServer(t, withAdmin("", fr))
	for _, key := range []string{"", "anything"} {
		if rec := do(router, http.MethodPost, "/admin/dlq/replay", key, "", ""); rec.Code != http.StatusNotFound {
			t.Errorf("key %q: status = %d, want 404", key, rec.Code)
		}
	}
	if len(fr.limits) != 0 {
		t.Error("replay ran with admin turned off")
	}
}
