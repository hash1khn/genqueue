package worker

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
)

// samples is how many observations a histogram series holds.
func samples(t *testing.T, o prometheus.Observer) uint64 {
	t.Helper()
	var m dto.Metric
	if err := o.(prometheus.Metric).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}

// A job that fails once and then succeeds is counted the way the dashboard
// reads it: one retry, two waits in the queue, two attempts' GPU time (one of
// it wasted), one end-to-end time. The metrics are process-wide, so the test
// compares before and after.
func TestWorkerMetrics(t *testing.T) {
	e := newEnv(t)
	e.startRelay(t)
	const model = "mock-image-hq" // no other worker test uses it, so its series move only here
	prov := &fakeProvider{fn: func(_ context.Context, _ provider.Request, call int) (provider.Result, error) {
		time.Sleep(10 * time.Millisecond)
		if call == 1 {
			return provider.Result{}, fmt.Errorf("GPU out of memory: %w", provider.ErrTransient)
		}
		return provider.Result{Data: bytes.NewReader([]byte("img")), ContentType: "image/png", GPUTime: 250 * time.Millisecond}, nil
	}}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})

	var (
		retries   = telemetry.Retries.WithLabelValues(model, store.OutcomeTransientError)
		wasted    = telemetry.GPUSeconds.WithLabelValues(model, "pro", store.OutcomeTransientError)
		useful    = telemetry.GPUSeconds.WithLabelValues(model, "pro", store.OutcomeSucceeded)
		waits     = telemetry.JobWait.WithLabelValues("high")
		runsOK    = telemetry.JobRun.WithLabelValues(model, store.OutcomeSucceeded)
		e2e       = telemetry.JobE2E.WithLabelValues("high", model)
		retries0  = testutil.ToFloat64(retries)
		wasted0   = testutil.ToFloat64(wasted)
		useful0   = testutil.ToFloat64(useful)
		waits0    = samples(t, waits)
		runsOK0   = samples(t, runsOK)
		e2eCount0 = samples(t, e2e)
	)

	id := e.submit(t, model, "metrics")
	e.waitStatus(t, id, store.StatusSucceeded, 6*time.Second)
	waitFor(t, time.Second, "end-to-end observed", func() bool { return samples(t, e2e) == e2eCount0+1 })

	if d := testutil.ToFloat64(retries) - retries0; d != 1 {
		t.Errorf("retries rose by %v, want 1", d)
	}
	if d := testutil.ToFloat64(wasted) - wasted0; d < 0.01 || d > 1 {
		t.Errorf("wasted GPU seconds rose by %v, want the failed attempt's ~0.01s", d)
	}
	if d := testutil.ToFloat64(useful) - useful0; d != 0.25 {
		t.Errorf("useful GPU seconds rose by %v, want the provider's reported 0.25", d)
	}
	if d := samples(t, waits) - waits0; d != 2 {
		t.Errorf("queue waits observed %d times, want 2 (first try and the retry)", d)
	}
	if d := samples(t, runsOK) - runsOK0; d != 1 {
		t.Errorf("succeeded runs observed %d times, want 1", d)
	}
	waitFor(t, time.Second, "no busy workers", func() bool { return testutil.ToFloat64(telemetry.WorkersBusy) == 0 })
}
