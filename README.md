# genqueue

**A cost-aware job pipeline for GenAI inference, written in Go.**

Image and video generation is slow (seconds to minutes), expensive (GPU time), and flaky (provider timeouts, rate limits, OOMs). A plain synchronous API breaks down quickly under those conditions: requests time out, double-clicks pay for inference twice, a traffic spike makes everyone wait, and failed jobs disappear without a trace.

genqueue is my exploration of how to design the async layer that sits between users and GPUs: admission control, priority lanes, idempotent submission, retries that don't waste money, and enough observability to know what every generation actually cost.

> **Status:** 🚧 under active development. Benchmarks below will be filled in from real k6 runs, not estimates.

---

## Features (planned)

Items are ticked off in the [roadmap](#roadmap) as they land.

- **Idempotent submission**: `Idempotency-Key` header; replays return the original job, conflicting bodies are rejected. No double-billing.
- **Priority lanes**: paid traffic is served first, with weighted scheduling so free traffic is never starved.
- **Backpressure**: when the queue is too deep, the API returns `429` with a computed `Retry-After` instead of letting latency grow without limit.
- **Per-tenant limits**: rate limit (requests/min) and max in-flight jobs per tenant.
- **Reliable delivery**: transactional outbox (Postgres → Redis Streams), at-least-once delivery, idempotent workers, lease-based crash recovery.
- **Smart retries**: transient vs permanent error classification, exponential backoff with full jitter, durable delayed retries, dead-letter queue with replay.
- **Cancellation**: cancel queued jobs instantly; running jobs stop via context cancellation.
- **Live status**: Server-Sent Events, scaled across API instances via Redis Pub/Sub.
- **Cost accounting**: GPU-seconds per attempt, per tenant and per model, including **wasted** GPU time on failed attempts.
- **Observability**: Prometheus metrics, Grafana dashboard, OpenTelemetry traces across API → relay → worker.
- **Agent-ready**: an MCP server (TypeScript) so AI agents can submit, track, and cancel generations as tools.

## Architecture

```mermaid
flowchart LR
    client["Client / AI agent (MCP)"]
    api["API (Go)"]
    pg[("PostgreSQL<br/>jobs · outbox · attempts")]
    relay["Relay<br/>outbox → streams"]
    streams[["Redis Streams<br/>gen:q:high · gen:q:low"]]
    workers["Worker pool (Go)"]
    provider["Inference provider<br/>mock GPU · Replicate"]
    s3[("S3 · RustFS locally")]
    dlq[["gen:q:dead"]]
    pubsub(("Redis Pub/Sub"))

    client -- "POST /v1/generations" --> api
    api -- "1 tx: job + outbox row" --> pg
    relay -- "poll · SKIP LOCKED" --> pg
    relay -- "XADD" --> streams
    streams -- "XREADGROUP" --> workers
    workers --> provider
    workers -- "PUT output" --> s3
    workers -- "status · cost · retries via outbox" --> pg
    workers -- "permanent / exhausted" --> dlq
    workers -- "status events" --> pubsub
    pubsub --> api
    api -- "SSE" --> client
```

**PostgreSQL is the source of truth; Redis is the transport.** If Redis loses messages, a reconciler re-enqueues stuck jobs from Postgres. Full design: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Quickstart

Prerequisites: Go 1.27+ and Docker. Migrations run through `cmd/migrate` (the goose library with migrations embedded), so there is nothing else to install.

```bash
git clone https://github.com/hash1khn/genqueue && cd genqueue

cp .env.example .env   # optional: without a .env, make uses .env.example's local-stack defaults
make up                # Postgres 16, Redis 7, RustFS (S3), Prometheus, Grafana, Jaeger; waits until healthy
make migrate           # schema + two demo tenants (pro, free)
make run               # api, relay and worker together; Ctrl-C stops all three
```

Or run each binary in its own terminal: `make run-api`, `make run-relay`, `make run-worker`. Start more workers with a distinct `WORKER_ID` and `WORKER_METRICS_ADDR` each (`WORKER_ID=w2 WORKER_METRICS_ADDR=:9093 make run-worker`). Prometheus metrics are on `:8080/metrics` (API), `:9091/metrics` (worker) and `:9092/metrics` (relay). Outputs are stored in RustFS; its console is at http://localhost:9001 (`genqueue` / `genqueue-secret`).

| UI | URL |
|---|---|
| Grafana (the `genqueue` dashboard, no login locally) | http://localhost:3000 |
| Jaeger (one trace per job, across api, relay and worker) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |

Development and benchmarks run on the local stack. Configuration is env-only, so a hosted setup (Supabase, Upstash, Cloudflare R2) is a matter of changing `.env`; it is used only for a live demo. See [Hosted deployment](docs/ARCHITECTURE.md#hosted-deployment-m5). Run `make` to list the dev targets.

Submit a generation:

```bash
curl -s -X POST localhost:8080/v1/generations \
  -H "Authorization: Bearer gq_demo_pro" \
  -H "Idempotency-Key: $(uuidgen)" \
  -H "Content-Type: application/json" \
  -d '{"model":"mock-image-fast","prompt":"a lighthouse at dusk, watercolor"}'
```

```json
{
  "id": "0193a7c2-...",
  "status": "queued",
  "lane": "high",
  "links": {
    "self": "/v1/generations/0193a7c2-...",
    "events": "/v1/generations/0193a7c2-.../events"
  }
}
```

Watch it live:

```bash
curl -N localhost:8080/v1/generations/0193a7c2-.../events -H "Authorization: Bearer gq_demo_pro"
```

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/generations` | Submit a job (requires `Idempotency-Key`) |
| `GET` | `/v1/generations/{id}` | Job status, presigned output URL, attempts, cost |
| `GET` | `/v1/generations/{id}/events` | Live status via SSE: a `snapshot`, then `status`/`progress` events, then `done` |
| `DELETE` | `/v1/generations/{id}` | Cancel: `200` if nothing was running it, `202` if its worker has been told to stop |
| `POST` | `/admin/dlq/replay?limit=N` | Re-enqueue dead-lettered jobs (admin key; off when `ADMIN_API_KEY` is unset) |
| `GET` | `/healthz`, `/readyz` | Liveness, and readiness (Postgres + Redis) |
| `GET` | `/metrics` | Prometheus metrics (no auth, like the health checks) |

## Testing

```bash
make test    # unit + integration tests, race detector on, against a separate genqueue_test DB and Redis DB 1
make check   # gofmt, go vet, staticcheck, then make test: what every commit must pass
make hooks   # once per clone: run make check before every git push
make job ID=<generation id>   # one job's row, attempts, outbox row and stream state
make verify  # after a load test: every job terminal, nothing left open or queued, counters and GPU totals consistent
make bench   # the k6 load tests (k6 runs in Docker; stop make run first): writes docs/benchmarks.md
```

Integration tests run against real Postgres and Redis (they're skipped by a plain `go test ./...` without the stack). Beyond the happy path, they cover the failure cases the design exists for:

- 10 workers claiming the same job at once: exactly one runs it (`SELECT … FOR UPDATE`).
- Two relays polling together: every outbox row is published exactly once (`SKIP LOCKED`).
- A worker is killed mid-job: another one takes the message over (`XAUTOCLAIM`), reclaims the job after its lease expires, and finishes it; the lost attempt's GPU time is recorded as an estimate.
- A job 5× longer than the reclaim threshold runs once, and its message never moves (heartbeat resets its idle time).
- A worker that lost its lease can't overwrite the new owner's result (fenced writes), whether it notices at a heartbeat or only when saving the outcome.
- Transient errors retry through the outbox; permanent errors go straight to the DLQ. A poison job (its worker dies on every attempt) is failed and dead-lettered once its attempts run out, instead of being run again.
- A delayed retry published to an idle worker is claimed and run, never dropped as stale (the relay requeues before it publishes).
- 50 concurrent requests against a rate-limit bucket of 10 let exactly 10 through (the token bucket is one atomic Lua script); 50 concurrent submissions from a tenant with `max_in_flight` 5 admit exactly 5.
- Every way a job ends (succeeded, failed, cancelled while running, cancelled on a dead worker, retried and then finished) frees the tenant's in-flight slot exactly once.
- Two admins replaying the DLQ at once: each failed job is re-enqueued once, gets one outbox row and is counted in flight once.
- Cancelling a running job stops it in well under 1s (`gen:cancel` Pub/Sub), and the heartbeat still stops it if that signal is lost. A cancel and a claim racing on the same job never leave a worker running a job marked cancelled.

The worker tests scale timings down ~100× (300ms leases instead of 30s), so the suite runs in seconds.

## Benchmarks

`make up && make migrate && make bench` reproduces these on a fresh clone: `make bench` starts its own api, relay and workers, runs each k6 scenario, waits for the system to drain, checks the invariants (`make verify`) and writes [docs/benchmarks.md](docs/benchmarks.md), which has the per-scenario detail.

| Scenario | Load | Throughput | p95 queue wait | p95 end-to-end | Rejected (429) | Notes |
|---|---|---|---|---|---|---|
| Steady state | 25 jobs/s for 60s | 24.6 jobs/s | 100 ms | 701 ms | 0 | |
| Burst | 150 jobs/s for 30s, ~4× capacity | 37.8 jobs/s | 9.99 s | 10.46 s | 2963 | Excess turned away with `queue_full` instead of queueing without bound |
| Priority | free 60 + pro 10 jobs/s for 60s | 34.9 jobs/s | 15.72 s | 16.22 s | 1677 | p95 wait: pro 321 ms, free 15.76 s |
| Provider ~20% failures | 20 jobs/s for 60s | 17.7 jobs/s | 104 ms | 2.51 s | 0 | 12.6% of GPU time wasted on failed attempts; 60 of 1201 jobs failed for good |
| Idempotency | 50 VUs on 200 keys for 20s | 29.0 jobs/s | 5.06 s | 5.74 s | 0 | 79,018 requests → exactly 200 jobs; the rest were replays (200) or conflicts (409) |
| Kill a worker mid-job | 20 jobs/s; 1 of 2 workers SIGKILLed at 20s | 13.3 jobs/s | 3.17 s | 3.87 s | 0 | 3 jobs lost an attempt; all recovered, the last 1m10s after the kill |

Every scenario passed every invariant: all admitted jobs terminal, no open attempts, the outbox empty, GPU time adding up, in-flight counters matching Postgres.

Hardware: Apple M1, 8 cores, 16 GB · Workers: one process running 16 jobs at once (16 mock "GPUs", 250–500 ms a job, ≈40 jobs/s capacity) · Postgres and Redis in Docker · Scripts: [`loadtest/`](loadtest/)

## Design decisions

Each decision is recorded as an ADR with the alternatives I rejected:

- [ADR-0001](docs/adr/0001-postgres-source-of-truth-redis-transport.md): Postgres as source of truth, Redis Streams as transport
- [ADR-0002](docs/adr/0002-transactional-outbox.md): Transactional outbox instead of dual writes
- [ADR-0003](docs/adr/0003-at-least-once-idempotent-workers.md): At-least-once delivery + idempotent workers
- [ADR-0004](docs/adr/0004-priority-lanes-weighted-reads.md): Priority lanes with weighted reads
- [ADR-0005](docs/adr/0005-admission-control.md): Admission control instead of unbounded queues
- [ADR-0006](docs/adr/0006-durable-delayed-retries.md): Durable delayed retries via the outbox

## Observability

Grafana dashboard (`deploy/grafana/`) shows queue depth per lane, queue-wait, end-to-end and run-time percentiles, API latency by route, admission rejections by reason, retry and DLQ rates, and GPU-seconds spent vs wasted per model. Every job is one trace in Jaeger, from the `POST` through the outbox and the queue to each attempt's provider call and upload; every response carries its `X-Trace-Id`, and every log line about a job its `trace_id`. Setting `PPROF_ADDR` (e.g. `localhost:6060`) serves CPU and heap profiles on a separate port.

![Grafana dashboard during the benchmark run: jobs admitted and rejected, queue depth by lane, wait and end-to-end latency by lane, API latency, retries and DLQ, and GPU time useful vs wasted](docs/img/dashboard.png)

The dashboard during `make bench`: the burst's `queue_full` spike and the lane depth capped at 400, the low lane's wait climbing while the high lane's stays low under the priority test, and the flaky test's retries and wasted GPU time.

## Tech

Go · chi · pgx · PostgreSQL · Redis Streams · S3 (RustFS locally, Cloudflare R2 hosted) · Prometheus · Grafana · OpenTelemetry · Docker Compose · k6 · TypeScript (MCP server)

## Roadmap

- [x] M1: API, idempotent submission, Postgres schema
- [x] M2: Outbox relay, Redis Streams, worker pool, mock GPU provider, S3 outputs, crash recovery
- [x] M3: Retries + DLQ, cancellation, priority lanes, admission control, graceful shutdown
- [x] M4: Metrics, tracing, SSE, k6 benchmarks, ADRs
- [ ] M5: MCP server, real provider adapter, signed webhooks, Kubernetes + queue-depth autoscaling

## License

MIT
