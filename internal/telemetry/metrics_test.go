package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestStateCollector(t *testing.T) {
	c := StateCollector{
		Depth: func(_ context.Context, lane string) (int64, error) {
			if lane == "low" {
				return 0, errors.New("redis down")
			}
			return 42, nil
		},
		Lag: func(context.Context) (time.Duration, error) { return 1500 * time.Millisecond, nil },
		Log: slog.New(slog.DiscardHandler),
	}
	reg := prometheus.NewRegistry() // not the default one: this test must not register into it
	reg.MustRegister(c)

	// The low lane's depth couldn't be read, so it is left out rather than
	// reported as a wrong 0.
	want := `
# HELP genqueue_outbox_lag_seconds Age of the oldest due outbox row; grows if the relay falls behind.
# TYPE genqueue_outbox_lag_seconds gauge
genqueue_outbox_lag_seconds 1.5
# HELP genqueue_queue_depth Messages in the lane's stream (XLEN): waiting plus running.
# TYPE genqueue_queue_depth gauge
genqueue_queue_depth{lane="high"} 42
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want)); err != nil {
		t.Error(err)
	}
}
