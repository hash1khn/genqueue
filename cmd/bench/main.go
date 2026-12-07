// Command bench runs the k6 load tests against genqueue and writes the
// results to docs/benchmarks.md (make bench).
//
// It starts its own api, relay and worker for every scenario, with a fixed
// benchmark profile (below), so the numbers don't depend on whatever is in
// .env, and a scenario can change the worker (a flakier provider, a second
// worker to kill). k6 runs in Docker, so nothing needs installing. After each
// scenario it waits for the system to drain, checks the invariants (make
// verify), and computes the numbers from Postgres.
//
//	go run ./cmd/bench [-only steady,burst]
//
// Needs the compose stack (make up && make migrate), and nothing else
// listening on :8080, :9091–:9093 (stop make run first).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"github.com/hash1khn/genqueue/internal/bootstrap"
	"github.com/hash1khn/genqueue/internal/config"
	"github.com/hash1khn/genqueue/internal/store"
	"github.com/hash1khn/genqueue/internal/verify"
)

const k6Image = "grafana/k6:2.4.0"

// profile is the service configuration every scenario starts from: 16 jobs
// at once (16 "GPUs") on a mock image model taking 250–500ms, so capacity is
// about 16 / 0.375s ≈ 40 jobs/s. Tracing is off: the numbers measure the
// queue, not span export.
var profile = map[string]string{
	"WORKERS":                     "16",
	"MOCK_LATENCY_SCALE":          "0.25",
	"MOCK_FAILURE_SCALE":          "1",
	"QUEUE_MAX_BACKLOG_HIGH":      "400",
	"QUEUE_MAX_BACKLOG_LOW":       "400",
	"LOG_LEVEL":                   "warn",
	"OTEL_EXPORTER_OTLP_ENDPOINT": "",
}

type scenario struct {
	Name    string
	Script  string            // in loadtest/
	Load    string            // the "Load" column
	Env     map[string]string // service env on top of the profile
	K6Env   map[string]string
	Workers int           // worker processes; 0 means 1
	KillAt  time.Duration // if set, SIGKILL the first worker this long into the run
}

var scenarios = []scenario{
	{Name: "steady", Script: "steady.js", Load: "25 jobs/s for 60s (pro)"},
	{Name: "burst", Script: "burst.js", Load: "150 jobs/s for 30s (pro), ~4× capacity"},
	{Name: "priority", Script: "priority.js", Load: "free 60 jobs/s + pro 10 jobs/s for 60s"},
	{Name: "flaky", Script: "flaky.js", Load: "20 jobs/s for 60s, ~20% of attempts fail",
		// mock-image-fast fails 3% transiently and 0.5% permanently; ×6.67 is 20% and 3.3%.
		Env: map[string]string{"MOCK_FAILURE_SCALE": "6.67"}},
	{Name: "idempotency", Script: "idempotency.js", Load: "50 VUs on the same 200 keys for 20s"},
	{Name: "crash", Script: "steady.js", Load: "20 jobs/s for 60s; 1 of 2 workers SIGKILLed at 20s",
		Env: map[string]string{"WORKERS": "8"}, K6Env: map[string]string{"RATE": "20", "NAME": "crash"},
		Workers: 2, KillAt: 20 * time.Second},
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func run() error {
	only := flag.String("only", "", "comma-separated scenarios to run (default: all)")
	out := flag.String("out", "docs/benchmarks.md", "where to write the report")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if inUse(":8080") {
		return errors.New("something is listening on :8080; stop `make run` first (bench starts its own api, relay and worker)")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL+sep(cfg.DatabaseURL)+"search_path="+cfg.DBSchema)
	if err != nil {
		return err
	}
	defer pool.Close()
	rdb, err := bootstrap.ConnectRedis(ctx, cfg.RedisURL)
	if err != nil {
		return err
	}
	defer rdb.Close()
	if err := ensureBenchTenants(ctx, pool); err != nil {
		return err
	}
	st, err := store.New(ctx, cfg.DatabaseURL, cfg.DBSchema) // for the invariant checks
	if err != nil {
		return err
	}
	defer st.Close()

	fmt.Println("building binaries…")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", "bin/", "./cmd/api", "./cmd/relay", "./cmd/worker").CombinedOutput(); err != nil {
		return fmt.Errorf("go build: %v\n%s", err, out)
	}
	resultsDir, _ := filepath.Abs("loadtest/results")
	if err := os.MkdirAll(resultsDir, 0o755); err != nil {
		return err
	}

	r := &runner{pool: pool, v: verify.Verifier{DB: st, Redis: rdb}, results: resultsDir}
	var reports []report
	for _, s := range scenarios {
		if *only != "" && !slices.Contains(strings.Split(*only, ","), s.Name) {
			continue
		}
		fmt.Printf("\n=== %s: %s\n", s.Name, s.Load)
		rep, err := r.scenario(ctx, s)
		if err != nil {
			return fmt.Errorf("%s: %w", s.Name, err)
		}
		fmt.Println(rep.line())
		reports = append(reports, rep)
	}
	if len(reports) == 0 {
		return fmt.Errorf("no scenario matches -only %q", *only)
	}
	if err := os.WriteFile(*out, []byte(markdown(reports)), 0o644); err != nil {
		return err
	}
	fmt.Printf("\nreport written to %s\n", *out)
	return nil
}

type runner struct {
	pool    *pgxpool.Pool   // for the stats queries
	v       verify.Verifier // the make verify checks
	results string          // absolute path of loadtest/results
}

func (r *runner) scenario(ctx context.Context, s scenario) (report, error) {
	runID := s.Name + "-" + strings.ToLower(time.Now().Format("20060102t150405"))
	logFile, err := os.Create(filepath.Join(r.results, runID+".log"))
	if err != nil {
		return report{}, err
	}
	defer logFile.Close()

	// Start the services.
	env := map[string]string{}
	for k, v := range profile {
		env[k] = v
	}
	for k, v := range s.Env {
		env[k] = v
	}
	var procs []*proc
	defer func() {
		for _, p := range procs {
			p.stop(40 * time.Second) // the worker's shutdown grace is 30s
		}
	}()
	start := func(name, bin, readyURL string, extra map[string]string) (*proc, error) {
		p, err := startProc(name, bin, envWith(env, extra), logFile)
		if err != nil {
			return nil, err
		}
		procs = append(procs, p)
		return p, p.waitReady(ctx, readyURL, 20*time.Second)
	}
	if _, err := start("relay", "bin/relay", "http://localhost:9092/metrics", nil); err != nil {
		return report{}, err
	}
	var workers []*proc
	for i := range max(s.Workers, 1) {
		port := 9091 + 2*i // 9091, 9093: 9092 is the relay's
		w, err := start(fmt.Sprintf("worker %d", i+1), "bin/worker", fmt.Sprintf("http://localhost:%d/metrics", port), map[string]string{
			"WORKER_ID": fmt.Sprintf("bench-w%d", i+1), "WORKER_METRICS_ADDR": fmt.Sprintf(":%d", port),
		})
		if err != nil {
			return report{}, err
		}
		workers = append(workers, w)
	}
	if _, err := start("api", "bin/api", "http://localhost:8080/readyz", nil); err != nil {
		return report{}, err
	}

	// Crash scenario: kill the first worker mid-run, the way the OOM killer would.
	var killedAt time.Time
	killed := make(chan struct{})
	if s.KillAt > 0 {
		go func() {
			defer close(killed)
			select {
			case <-time.After(s.KillAt):
				killedAt = time.Now()
				workers[0].kill()
				fmt.Println("worker 1 killed (SIGKILL)")
			case <-ctx.Done():
			}
		}()
	} else {
		close(killed)
	}

	if err := r.k6(ctx, s, runID); err != nil {
		return report{}, err
	}
	<-killed

	// Drain, then check the invariants for the whole system.
	fmt.Println("load done; waiting for every job to finish…")
	idle, err := r.v.WaitIdle(ctx, 3*time.Minute, time.Second)
	if err != nil {
		return report{}, err
	}
	checks, err := r.v.Check(ctx)
	if err != nil {
		return report{}, err
	}

	rep := report{Scenario: s, RunID: runID, Drained: idle, Checks: checks}
	if rep.Stats, err = queryStats(ctx, r.pool, runID); err != nil {
		return report{}, err
	}
	name := s.Name
	if n := s.K6Env["NAME"]; n != "" {
		name = n
	}
	if rep.K6, err = readK6(filepath.Join(r.results, name+".k6.json")); err != nil {
		return report{}, err
	}
	if !killedAt.IsZero() {
		if rep.CrashAffected, rep.CrashRecovery, err = crashStats(ctx, r.pool, runID, killedAt); err != nil {
			return report{}, err
		}
	}
	return rep, nil
}

// k6 runs one script in Docker. host.docker.internal is the host from inside
// the container (Docker Desktop provides it; --add-host does on Linux).
func (r *runner) k6(ctx context.Context, s scenario, runID string) error {
	scripts, _ := filepath.Abs("loadtest")
	args := []string{"run", "--rm", "--add-host", "host.docker.internal:host-gateway",
		"-v", scripts + ":/scripts:ro", "-v", r.results + ":/results",
		"-e", "BASE_URL=http://host.docker.internal:8080", "-e", "RUN_ID=" + runID}
	for k, v := range s.K6Env {
		args = append(args, "-e", k+"="+v)
	}
	args = append(args, k6Image, "run", "--quiet", "/scripts/"+s.Script)
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("k6: %w", err)
	}
	return nil
}

// ensureBenchTenants creates (or resets) the two tenants the scripts use.
// Their limits are high enough that only the queue-depth limit applies, so
// the burst test measures backpressure rather than per-tenant quotas.
func ensureBenchTenants(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		INSERT INTO tenants (name, tier, api_key_hash, rate_limit_per_min, max_in_flight) VALUES
		  ('bench-pro',  'pro',  sha256(convert_to('gq_bench_pro',  'UTF8')), 1000000, 100000),
		  ('bench-free', 'free', sha256(convert_to('gq_bench_free', 'UTF8')), 1000000, 100000)
		ON CONFLICT (api_key_hash) DO UPDATE
		   SET rate_limit_per_min = EXCLUDED.rate_limit_per_min, max_in_flight = EXCLUDED.max_in_flight`)
	if err != nil {
		return fmt.Errorf("create bench tenants: %w", err)
	}
	return nil
}

func inUse(addr string) bool {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return true
	}
	ln.Close()
	return false
}

func sep(url string) string {
	if strings.Contains(url, "?") {
		return "&"
	}
	return "?"
}

// hardware describes the machine, for the report.
func hardware() string {
	cpu := runtime.GOARCH
	if out, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
		cpu = strings.TrimSpace(string(out))
	}
	mem := ""
	if out, err := exec.Command("sysctl", "-n", "hw.memsize").Output(); err == nil {
		var b int64
		fmt.Sscan(strings.TrimSpace(string(out)), &b) //nolint:errcheck
		mem = fmt.Sprintf(", %d GB RAM", b>>30)
	}
	return fmt.Sprintf("%s, %d cores%s, %s", cpu, runtime.NumCPU(), mem, runtime.GOOS)
}
