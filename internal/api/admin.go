package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/hash1khn/genqueue/internal/auth"
	"github.com/hash1khn/genqueue/internal/dlq"
)

// DLQReplayer replays dead-lettered jobs. *dlq.Replayer satisfies it.
type DLQReplayer interface {
	Replay(ctx context.Context, limit int) (dlq.Result, error)
}

const (
	defaultReplayLimit = 100
	maxReplayLimit     = 1000
)

// requireAdmin lets a request through only with "Authorization: Bearer
// <ADMIN_API_KEY>". Tenant API keys don't work here, and the admin key
// doesn't work on /v1.
func requireAdmin(adminKey string) func(http.Handler) http.Handler {
	want := sha256.Sum256([]byte(adminKey))
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key, ok := auth.BearerToken(r.Header.Get("Authorization"))
			// Compare hashes in constant time. A plain == returns as soon as a
			// byte differs, so how long it takes would hint at how much of a
			// guess was right. Hashing first also hides the key's length.
			got := sha256.Sum256([]byte(key))
			if !ok || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
				unauthorized(w, "this endpoint needs the admin key")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

type admin struct {
	dlq DLQReplayer
	log *slog.Logger
}

// replayDLQ handles POST /admin/dlq/replay?limit=N: re-enqueue up to N
// dead-lettered jobs, oldest first (default 100, at most 1000). Responds
// 200 with what it did: {"replayed": [ids], "skipped": n, "remaining": n}.
// Call it again while remaining > 0.
func (a *admin) replayDLQ(w http.ResponseWriter, r *http.Request) {
	limit := defaultReplayLimit
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxReplayLimit {
			writeError(w, http.StatusBadRequest, codeInvalidRequest,
				"limit must be a whole number from 1 to "+strconv.Itoa(maxReplayLimit))
			return
		}
		limit = n
	}

	// Once started, finish even if the caller hangs up: a replay cut off
	// halfway is safe, but finishing what was started is tidier.
	res, err := a.dlq.Replay(context.WithoutCancel(r.Context()), limit)
	if err != nil {
		internalError(w, r, a.log, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
