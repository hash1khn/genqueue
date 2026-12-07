// Command verify checks the invariants a load test must leave intact (see
// internal/verify). It first waits for the system to drain, then prints one
// line per invariant and exits 1 if any failed.
//
//	go run ./cmd/verify [-wait 60s]
//
// Run it while the relay and a worker are still up: draining needs them.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/hash1khn/genqueue/internal/bootstrap"
	"github.com/hash1khn/genqueue/internal/verify"
)

func main() {
	ok, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "verify:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func run() (bool, error) {
	wait := flag.Duration("wait", 60*time.Second, "how long to wait for in-flight jobs to finish first")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	deps, err := bootstrap.Start(ctx, "verify")
	if err != nil {
		return false, err
	}
	defer deps.Close()

	v := verify.Verifier{DB: deps.DB, Redis: deps.Redis}
	idle, err := v.WaitIdle(ctx, *wait, 500*time.Millisecond)
	if err != nil {
		return false, err
	}
	if !idle {
		fmt.Printf("still busy after %s; checking anyway\n", *wait)
	}

	results, err := v.Check(ctx)
	if err != nil {
		return false, err
	}
	allOK := true
	for _, r := range results {
		if r.OK {
			fmt.Printf("PASS  %s\n", r.Name)
			continue
		}
		allOK = false
		fmt.Printf("FAIL  %s: %s\n", r.Name, r.Detail)
	}
	return allOK, nil
}
