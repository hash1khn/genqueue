package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/hash1khn/genqueue/internal/testutil"
)

// A POST continues the caller's trace, answers with its trace ID, and stores
// a traceparent in that trace with the job, for the relay and worker to continue.
func TestSubmitContinuesTheCallersTrace(t *testing.T) {
	spans := testutil.RecordSpans(t)
	router, fs := testServer(t)
	const callerTrace, callerSpan = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"

	req := httptest.NewRequest(http.MethodPost, "/v1/generations", strings.NewReader(validBody))
	req.Header.Set("Authorization", "Bearer pro-key")
	req.Header.Set("Idempotency-Key", uuid.NewString())
	req.Header.Set("traceparent", "00-"+callerTrace+"-"+callerSpan+"-01")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var created createResponse
	if err := json.NewDecoder(rec.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}

	if got := rec.Header().Get("X-Trace-Id"); got != callerTrace {
		t.Errorf("X-Trace-Id = %q, want the caller's %s", got, callerTrace)
	}
	if tp := fs.traceOf[created.ID]; !strings.HasPrefix(tp, "00-"+callerTrace+"-") {
		t.Errorf("job stored traceparent %q, want one in trace %s", tp, callerTrace)
	}

	var server bool
	for _, s := range spans.Ended() {
		if s.Name() == "POST /v1/generations" {
			server = true
			if s.Parent().SpanID().String() != callerSpan {
				t.Errorf("server span's parent = %s, want the caller's span %s", s.Parent().SpanID(), callerSpan)
			}
		}
	}
	if !server {
		t.Error(`no "POST /v1/generations" span`)
	}
}

// Prometheus scrapes and health checks don't make traces.
func TestOpsEndpointsAreNotTraced(t *testing.T) {
	spans := testutil.RecordSpans(t)
	router, _ := testServer(t)
	for _, path := range []string{"/metrics", "/healthz"} {
		rec := do(router, http.MethodGet, path, "", "", "")
		if rec.Header().Get("X-Trace-Id") != "" {
			t.Errorf("%s answered with a trace ID", path)
		}
	}
	if n := len(spans.Ended()); n != 0 {
		t.Errorf("%d spans recorded, want 0", n)
	}
}
