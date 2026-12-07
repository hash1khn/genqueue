package worker

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/trace"

	"github.com/hash1khn/genqueue/internal/provider"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/telemetry"
	"github.com/hash1khn/genqueue/internal/testutil"
)

// M4: one trace shows a job's whole journey. The job is created with a
// traceparent (as the API does), fails once and is retried through the
// outbox. Every relay and worker span, both attempts included, must land in
// the submitter's trace, chained parent to child.
func TestOneTraceFromSubmitToFinish(t *testing.T) {
	spans := testutil.RecordSpans(t)
	e := newEnv(t)
	e.startRelay(t)
	prov := &fakeProvider{fn: func(_ context.Context, _ provider.Request, call int) (provider.Result, error) {
		if call == 1 {
			return provider.Result{}, fmt.Errorf("GPU out of memory: %w", provider.ErrTransient)
		}
		return provider.Result{Data: bytes.NewReader([]byte("img")), ContentType: "image/png", GPUTime: time.Millisecond}, nil
	}}
	e.startPool(t, fastConfig("w1"), prov, &memUploader{})

	// The "API request": a root span whose traceparent goes on the outbox row.
	ctx, root := telemetry.Tracer().Start(context.Background(), "POST /v1/generations")
	g, _, err := e.s.CreateGeneration(ctx, store.NewGeneration{
		TenantID: e.tn.ID, IdempotencyKey: "traced", RequestHash: []byte("traced"),
		Model: "mock-image-fast", Prompt: "p", Params: []byte(`{}`), Lane: "high",
		Traceparent: telemetry.Traceparent(ctx),
	})
	if err != nil {
		t.Fatal(err)
	}
	root.End()
	if ok, err := e.adm.Acquire(context.Background(), e.tn.ID, 1000); err != nil || !ok {
		t.Fatalf("acquire slot: (%v, %v)", ok, err)
	}
	e.waitStatus(t, g.ID, store.StatusSucceeded, 6*time.Second)

	// The worker ends job.handle after recording the outcome: wait for the second.
	var ended []trace.ReadOnlySpan
	waitFor(t, 2*time.Second, "both attempts' spans", func() bool {
		ended = spans.Ended()
		return count(ended, "job.handle") == 2
	})

	traceID := root.SpanContext().TraceID()
	byID := map[string]trace.ReadOnlySpan{}
	for _, s := range ended {
		if s.SpanContext().TraceID() != traceID {
			t.Errorf("span %q is in trace %s, not the submitter's %s", s.Name(), s.SpanContext().TraceID(), traceID)
		}
		byID[s.SpanContext().SpanID().String()] = s
	}
	for name, want := range map[string]int{
		"outbox.wait": 2, "queue.publish": 2, "queue.wait": 2, "job.handle": 2,
		"store.claim": 2, "provider.generate": 2, "storage.put": 1, "store.finish": 2,
	} {
		if got := count(ended, name); got != want {
			t.Errorf("%d %q spans, want %d", got, name, want)
		}
	}

	// The successful upload's ancestry runs through both attempts back to the
	// root: the retry was published under the first attempt's job.handle.
	var path []string
	for s := find(ended, "storage.put"); s != nil; s = byID[s.Parent().SpanID().String()] {
		path = append(path, s.Name())
	}
	want := []string{"storage.put", "job.handle", "queue.publish", "job.handle", "queue.publish", "POST /v1/generations"}
	if !slices.Equal(path, want) {
		t.Errorf("ancestry of storage.put =\n %v\nwant\n %v", path, want)
	}
}

func count(spans []trace.ReadOnlySpan, name string) int {
	n := 0
	for _, s := range spans {
		if s.Name() == name {
			n++
		}
	}
	return n
}

func find(spans []trace.ReadOnlySpan, name string) trace.ReadOnlySpan {
	for _, s := range spans {
		if s.Name() == name {
			return s
		}
	}
	return nil
}
