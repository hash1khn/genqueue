package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/hash1khn/genqueue/internal/telemetry"
)

// The metrics are process-wide, and other tests in this package move them
// too, so these tests compare before and after rather than absolute values.

func TestMetricsCountAdmissionsAndRejections(t *testing.T) {
	router, _ := testServer(t, withAdmission(&fakeAdmitter{}, nil))
	admitted := telemetry.JobsAdmitted.WithLabelValues("low", "mock-image-fast")
	rejected := telemetry.JobsRejected.WithLabelValues(telemetry.RejectTenantConcurrency)
	admittedBefore, rejectedBefore := testutil.ToFloat64(admitted), testutil.ToFloat64(rejected)

	// free-key's tenant may have 2 jobs in flight: two 202s, then a 429.
	for i, want := range []int{http.StatusAccepted, http.StatusAccepted, http.StatusTooManyRequests} {
		if code, _, _ := post(router, "free-key", uuid.NewString()); code != want {
			t.Fatalf("request %d: status %d, want %d", i, code, want)
		}
	}
	if got := testutil.ToFloat64(admitted) - admittedBefore; got != 2 {
		t.Errorf("admitted{low,mock-image-fast} rose by %v, want 2", got)
	}
	if got := testutil.ToFloat64(rejected) - rejectedBefore; got != 1 {
		t.Errorf("rejected{tenant_concurrency} rose by %v, want 1", got)
	}
}

// /metrics labels requests by route pattern, never by raw path: a job ID in a
// label would create a new time series for every job.
func TestMetricsUseRoutePatterns(t *testing.T) {
	router, _ := testServer(t)
	rec := do(router, http.MethodPost, "/v1/generations", "pro-key", uuid.NewString(), validBody)
	var created createResponse
	if err := json.NewDecoder(rec.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if rec := do(router, http.MethodGet, "/v1/generations/"+created.ID, "pro-key", "", ""); rec.Code != http.StatusOK {
		t.Fatalf("GET status %d", rec.Code)
	}
	do(router, http.MethodGet, "/no/such/path", "", "", "")

	rec = do(router, http.MethodGet, "/metrics", "", "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`genqueue_http_request_duration_seconds_count{code="200",method="GET",route="/v1/generations/{id}"}`,
		`genqueue_http_request_duration_seconds_count{code="202",method="POST",route="/v1/generations"}`,
		`route="unmatched"`,
		`genqueue_jobs_rejected_total{reason="queue_full"}`, // exists at 0 before any rejection
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics has no %s", want)
		}
	}
	for _, leak := range []string{created.ID, "/no/such/path"} {
		if strings.Contains(body, leak) {
			t.Errorf("/metrics contains the raw path %q", leak)
		}
	}
}
