package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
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

// Profiles are served on their own listener only: never on the metrics port
// (which Prometheus, and so anyone who can reach it, scrapes).
func TestProfilesOnlyOnThePprofPort(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(slog.DiscardHandler)
	metricsAddr, pprofAddr := freeAddr(t), freeAddr(t)
	if err := ServeMetrics(ctx, metricsAddr, log); err != nil {
		t.Fatal(err)
	}
	if err := ServePprof(ctx, pprofAddr, log); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		addr, path string
		want       int
	}{
		{pprofAddr, "/debug/pprof/", http.StatusOK},
		{pprofAddr, "/debug/pprof/cmdline", http.StatusOK},
		{pprofAddr, "/debug/pprof/goroutine?debug=1", http.StatusOK},
		{pprofAddr, "/metrics", http.StatusNotFound},
		{metricsAddr, "/metrics", http.StatusOK},
		{metricsAddr, "/debug/pprof/", http.StatusNotFound},
		{metricsAddr, "/debug/pprof/cmdline", http.StatusNotFound},
	} {
		resp, err := http.Get("http://" + c.addr + c.path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Errorf("GET %s%s = %d, want %d", c.addr, c.path, resp.StatusCode, c.want)
		}
	}
}

// freeAddr is a localhost address with a port nothing is listening on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}
