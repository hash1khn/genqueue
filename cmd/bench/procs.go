package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// proc is one genqueue binary started for a scenario.
type proc struct {
	name string
	cmd  *exec.Cmd
	done chan struct{} // closed when the process has exited
}

// startProc runs bin with env, sending its output to logs.
func startProc(name, bin string, env []string, logs io.Writer) (*proc, error) {
	cmd := exec.Command(bin)
	cmd.Env = env // on duplicate keys the last one wins, so later entries override os.Environ()
	cmd.Stdout, cmd.Stderr = logs, logs
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	p := &proc{name: name, cmd: cmd, done: make(chan struct{})}
	go func() {
		cmd.Wait() //nolint:errcheck // a SIGKILLed or SIGTERMed process "fails"; that's expected
		close(p.done)
	}()
	return p, nil
}

// stop asks the process to shut down gracefully (what Docker or Kubernetes
// would send), and kills it if it hasn't exited after timeout.
func (p *proc) stop(timeout time.Duration) {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(timeout):
		p.kill()
	}
}

// kill is a crash: no shutdown code runs, leases are left to expire.
func (p *proc) kill() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

// waitReady polls url until it answers 200, the process exits, or timeout passes.
func (p *proc) waitReady(ctx context.Context, url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-p.done:
			return fmt.Errorf("%s exited during startup (see its log)", p.name)
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s not ready at %s after %s", p.name, url, timeout)
		}
	}
}

// envWith is the current environment plus overrides, later ones winning.
func envWith(overrides ...map[string]string) []string {
	env := os.Environ()
	for _, o := range overrides {
		for k, v := range o {
			env = append(env, k+"="+v)
		}
	}
	return env
}
