# genqueue: architecture and build spec

This is the spec to build against. It covers the components, data model, job lifecycle, failure handling, API contract, and milestones with "done when" criteria. Choices with real trade-offs are flagged **→ ADR** and recorded in `docs/adr/`.

---

## 1. Components

| Binary | Responsibility |
|---|---|
| `cmd/api` | HTTP API: auth, validation, idempotency, rate limiting, admission control, job creation, SSE fan-out |
| `cmd/relay` | Polls the `outbox` table and publishes to Redis Streams; runs the **reconciler** (re-enqueues stuck jobs, resyncs counters) |
| `cmd/worker` | Worker pool: claims jobs, calls the provider, stores output, records cost, schedules retries, sends failures to the DLQ |
| `mcp/` (TS, M5) | MCP server that wraps the HTTP API as agent tools |

Three binaries rather than one so they can be scaled independently: workers scale with GPU capacity, the API with traffic, and you only need one or two relays.

### Infrastructure

Every binary is configured only through environment URLs (`DATABASE_URL`, `REDIS_URL`, `S3_*`, `OTEL_*`; see `.env.example`), so the same build runs against either environment:

| | Local: `deploy/docker-compose.yml` (development and benchmarks) | Hosted (M5 live demo) |
|---|---|---|
| Postgres | PostgreSQL 16 | Supabase, via the **session** pooler |
| Redis | Redis 7, AOF on | Upstash (TLS, `rediss://`) |
| Object storage | RustFS (added in M2; MinIO stopped publishing community images) | Cloudflare R2 (S3 API) |
| Metrics, traces | Prometheus (scrapes the binaries on the host), Grafana (provisioned dashboard `deploy/grafana/dashboards/genqueue.json`), Jaeger v2 (OTLP on `:4318`, in-memory) | Grafana Cloud (OTLP) |

Tables live in a dedicated `genqueue` schema in every environment, not `public`. Supabase is the reason (see below), and using the same schema everywhere means migrations and queries don't change between environments.

### Hosted deployment (M5)

Development and benchmarks run locally on Docker; hosted is only for a live demo.

**Supabase**
- Connect through the **session pooler** (port 5432, IPv4). The transaction pooler (port 6543) breaks two things this design relies on: pgx's prepared-statement cache, and the session-level `pg_try_advisory_lock` that the reconciler uses. The direct connection is IPv6-only unless you buy the IPv4 add-on.
- Create the tables in a dedicated `genqueue` schema, not `public`. Supabase automatically exposes `public` through its Data API, and `tenants` holds key hashes and webhook secrets. The service sets `search_path` on connect.
- Free projects pause after about a week of inactivity, so unpause the project before a demo.

**Upstash**
- The free tier is a monthly **command budget** (500K at the time of writing), and every command counts, including blocking reads that return nothing.
- With the spec's defaults (2s blocking reads, `XAUTOCLAIM` on two lanes every 15s), one idle worker process sends about 38 commands a minute. At that rate the free tier lasts about 9 days of continuous running for one worker, or about 2 days for four.
- Each job costs roughly 12–15 commands (rate limit, admission, `XADD`, events, heartbeats, ack), so a 10k-job load test uses about 30% of the monthly budget.
- On the free tier, run 1 worker with `WORKER_BLOCK_MS=10000` and `AUTOCLAIM_INTERVAL=60s`. Run load tests on the local stack, or on pay-as-you-go ($0.20 per 100K commands at the time of writing).
- Upstash is not stock Redis. Before the demo, prove that `XREADGROUP … BLOCK`, `XAUTOCLAIM`, `XCLAIM … JUSTID`, `EVAL` and Pub/Sub behave as expected against it.
- Redis-restart detection through `INFO server` `run_id` (§4.2) may not apply, because Upstash storage is durable. The time-based reconciler stays as the backstop.

**Latency**
- Put Supabase, Upstash, R2 and the demo binaries in the same region. A claim is several round trips, so cross-region latency makes the demo feel slow.
- Benchmark numbers always come from the local stack. Over a network link they would measure the internet rather than the design.

---

## 2. Repo layout

```
genqueue/
├── cmd/
│   ├── api/main.go
│   ├── relay/main.go
│   ├── worker/main.go
│   ├── migrate/main.go   # goose library, migrations embedded
│   ├── verify/main.go    # make verify: post-load-test invariants
│   └── bench/            # make bench: runs the k6 scenarios, writes docs/benchmarks.md
├── internal/
│   ├── api/          # handlers, middleware, request/response types
│   ├── auth/         # API key → tenant
│   ├── config/       # env config
│   ├── store/        # Postgres repository (pgx, optionally sqlc)
│   ├── queue/        # Redis Streams: publish, consume, ack, autoclaim, DLQ
│   ├── dlq/          # admin DLQ replay
│   ├── outbox/       # relay loop + reconciler
│   ├── worker/       # pool, lease heartbeat, retry policy
│   ├── provider/     # Provider interface, mock GPU, Replicate adapter
│   ├── storage/      # S3 client (RustFS, R2), presigned URLs
│   ├── ratelimit/    # Redis token bucket (Lua)
│   ├── admission/    # queue depth + tenant in-flight checks (Lua)
│   ├── events/       # Pub/Sub publish + SSE streaming
│   ├── telemetry/    # Prometheus metrics, OTel setup, slog
│   └── verify/       # the invariant checks behind make verify and make bench
├── migrations/       # goose SQL migrations + seed, embedded via //go:embed
├── deploy/           # docker-compose.yml (local stack), prometheus.yml, grafana dashboards
├── loadtest/         # k6 scripts (results/ is gitignored)
├── mcp/              # TypeScript MCP server (M5)
├── docs/
│   ├── ARCHITECTURE.md
│   └── adr/
└── Makefile
```

**Libraries:** `go-chi/chi/v5`, `jackc/pgx/v5`, `pressly/goose/v3`, `redis/go-redis/v9`, `aws/aws-sdk-go-v2` (S3, works with RustFS and R2), `prometheus/client_golang`, `go.opentelemetry.io/otel`, `log/slog` (stdlib), `caarlos0/env`. Integration tests use the compose stack rather than testcontainers (see §8). Optional: `sqlc` for typed queries.

---

## 3. Data model (PostgreSQL)

```sql
CREATE TYPE gen_status AS ENUM
  ('queued', 'running', 'retry_scheduled', 'succeeded', 'failed', 'cancelled');
CREATE TYPE tenant_tier AS ENUM ('free', 'pro');

CREATE TABLE tenants (
  id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name               text NOT NULL,
  tier               tenant_tier NOT NULL DEFAULT 'free',
  api_key_hash       bytea NOT NULL UNIQUE,          -- sha256(api key); never store raw keys
  rate_limit_per_min int NOT NULL DEFAULT 60,
  max_in_flight      int NOT NULL DEFAULT 5,          -- queued + retry_scheduled + running
  webhook_url        text,
  webhook_secret     text,
  created_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE generations (
  id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id        uuid NOT NULL REFERENCES tenants(id),
  idempotency_key  text NOT NULL,
  request_hash     bytea NOT NULL,                    -- sha256 of canonical request body
  model            text NOT NULL,
  prompt           text NOT NULL,
  params           jsonb NOT NULL DEFAULT '{}',
  lane             text NOT NULL CHECK (lane IN ('high', 'low')),
  status           gen_status NOT NULL DEFAULT 'queued',
  attempts         int NOT NULL DEFAULT 0,
  max_attempts     int NOT NULL DEFAULT 4,
  cancel_requested boolean NOT NULL DEFAULT false,
  lease_owner      text,                              -- worker id
  lease_expires_at timestamptz,
  output_key       text,                              -- S3 object key
  last_error       text,
  gpu_ms_total     bigint NOT NULL DEFAULT 0,         -- all attempts, including failed ones
  created_at       timestamptz NOT NULL DEFAULT now(),
  queued_at        timestamptz NOT NULL DEFAULT now(), -- last time the job entered 'queued'
  started_at       timestamptz,
  finished_at      timestamptz,
  UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX ON generations (status, queued_at);
CREATE INDEX ON generations (tenant_id, created_at DESC);

CREATE TABLE generation_attempts (
  generation_id    uuid NOT NULL REFERENCES generations(id),
  attempt          int  NOT NULL,
  worker_id        text NOT NULL,
  started_at       timestamptz NOT NULL,
  finished_at      timestamptz,
  outcome          text,      -- NULL while running; succeeded | transient_error | permanent_error | timeout | cancelled | lease_lost
  error            text,
  gpu_ms           bigint NOT NULL DEFAULT 0,
  gpu_ms_estimated boolean NOT NULL DEFAULT false,  -- true when measured only up to the last heartbeat (crashed worker)
  PRIMARY KEY (generation_id, attempt)
);

CREATE TABLE outbox (
  id            bigserial PRIMARY KEY,
  generation_id uuid NOT NULL REFERENCES generations(id),
  lane          text NOT NULL,
  traceparent   text,                                 -- W3C trace context, carried into the stream message
  available_at  timestamptz NOT NULL DEFAULT now(),   -- future = delayed retry
  created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON outbox (available_at);
CREATE INDEX ON outbox (generation_id);              -- reconciler's "has no outbox row" lookup
```

`queued_at` exists because `created_at` can't tell the reconciler how long a job has been waiting *this time*: a job that has been retrying for 10 minutes and was just re-queued is not stuck.

**Seed:** two tenants, `demo-pro` (pro → high lane, key `gq_demo_pro`) and `demo-free` (free → low lane, key `gq_demo_free`).

### Redis keys

| Key | Type | Purpose |
|---|---|---|
| `gen:q:high`, `gen:q:low` | Stream | Job transport. Consumer group `workers`. Fields: `generation_id`, `attempt`, `traceparent`, `enqueued_at` |
| `gen:q:dead` | Stream | DLQ: `generation_id`, `reason`, `last_error`, `failed_at` |
| `gen:events:{id}` | Pub/Sub channel | Status/progress events for SSE |
| `gen:cancel` | Pub/Sub channel | Cancel signals to whichever worker holds the job (fast path; the heartbeat is the fallback) |
| `rl:{tenant_id}` | Hash | Token bucket state (updated atomically via Lua) |
| `inflight:{tenant_id}` | String counter | Queued + retry_scheduled + running jobs per tenant. A fast approximation: Postgres is authoritative and the reconciler resyncs it |
| `tput:{lane}:{unix_second}` | String counter | Messages workers finished on the lane in that second (expires after 60s). The last 30 complete seconds, averaged, are the lane's throughput for `queue_full`'s `Retry-After` |

---

## 4. Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> queued: POST admitted
    queued --> running: worker claims lease
    running --> succeeded
    running --> retry_scheduled: transient error or timeout, attempts left
    retry_scheduled --> queued: relay publishes after backoff
    running --> failed: permanent error or attempts exhausted
    queued --> cancelled: DELETE
    retry_scheduled --> cancelled: DELETE
    running --> cancelled: DELETE, context cancelled
    running --> cancelled: cancel requested, lease expired
    running --> running: lease expired, reclaimed by another worker
    failed --> queued: admin DLQ replay
    succeeded --> [*]
    failed --> [*]
    cancelled --> [*]
```

### 4.1 Submission (API)

1. Authenticate: hash the bearer key, look up the tenant (cache it in memory for 60s).
2. Validate the body: known model, prompt length, param bounds.
3. Compute `request_hash = sha256(canonical JSON)`.
4. **Idempotency check:** `SELECT` by `(tenant_id, idempotency_key)`.
   - Found with the same hash → `200` with the existing job (no new work).
   - Found with a different hash → `409 idempotency_key_reused`.
5. **Rate limit:** token bucket per tenant → `429 rate_limited` with `Retry-After` (the wait for the next token, rounded up to whole seconds). The bucket refills at `rate_limit_per_min / 60` tokens a second and holds up to ten seconds' worth (at least 1), so a quiet tenant can send a short burst but not a whole minute's quota at once. It is one Lua script (`internal/ratelimit/token_bucket.lua`) reading Redis's own `TIME`: the read, the refill and the spend are atomic, so concurrent requests can't both spend the last token (`TestConcurrentRequestsCannotOverspend`). It runs after the idempotency check, so replays are free. If Redis is unreachable the API **fails open** and lets the request through: the limit protects capacity, not correctness, and the outbox already lets the API accept jobs while Redis is down.
6. **Admission control** (→ ADR-0005, `internal/admission`), side-effect-free check first:
   - Lane backlog (`XLEN gen:q:{lane}`) ≥ `QUEUE_MAX_BACKLOG_{LANE}` (env, per lane; defaults 2000 high, 1000 low) → `429 queue_full` with `Retry-After = ceil(backlog / throughput)`, clamped to 1–120s. Throughput is the lane's finished messages per second over the last 30 complete seconds (`tput:{lane}:{second}`, counted by workers on every acked outcome). If it is 0 (cold start, no workers running), use 120s.
   - **Tenant concurrency, atomically:** one Lua script does "if `inflight:{tenant}` ≥ `max_in_flight` then reject, else `INCR`" → `429 tenant_concurrency` with `Retry-After: 5`. A separate `GET` then `INCR` would let concurrent requests from one tenant all pass the check (`TestConcurrentAcquireCannotOvershoot`: 50 at once against a limit of 5 admitted 21–36 that way).
   - **Releasing the slot:** exactly once per admitted job, by whoever makes its one transition to `succeeded`, `failed` or `cancelled`: the worker after its fenced `Finish` (not for `retry_scheduled`: a job waiting for a retry still holds its slot), the worker on `ClaimFailed`/`ClaimCancelled`, the API on a `200` cancel, the reconciler for abandoned jobs. The release never takes the counter below 0.
   - **Redis down:** the backlog check is skipped (the per-tenant limits still bound what piles up in the outbox), and the tenant limit is counted in Postgres instead (`CountInFlight`), which isn't atomic but keeps the limit roughly in force.
7. **One transaction:** `INSERT generations` + `INSERT outbox` (with the request's `traceparent`).
   - Unique violation on the idempotency key (two concurrent identical requests): this request lost the race. Release its slot (the winner's job holds one), re-read, and return the winner (`200` if the hash matches, `409` if not).
   - Any other failure: release the slot and return `5xx`. Releases use a context detached from the request, so a client hanging up can't leak a slot.
8. Return `202`.

**Why the outbox (→ ADR-0002):** writing to Postgres and then `XADD`ing is a dual write. If the process dies between the two, the job sits in `queued` forever. With the outbox, the job and its "please publish me" row commit together.

**The in-flight counter can still drift**: the API can die between the Lua `INCR` and the commit, and a Redis restart can lose recent writes or reset the key. Because of this, the counter is used only for fast admission decisions, and the reconciler resets it from Postgres every cycle (§4.2). The worst case is a tenant being over- or under-limited for one reconciler interval.

### 4.2 Relay

Every ~100 ms:

```sql
BEGIN;
SELECT id, generation_id, lane, traceparent FROM outbox
 WHERE available_at <= now()
 ORDER BY available_at
 LIMIT 100
 FOR UPDATE SKIP LOCKED;
UPDATE generations SET status='queued', queued_at=now()
 WHERE id = ANY($generation_ids) AND status='retry_scheduled';
-- for each row: XADD gen:q:{lane} * generation_id ... traceparent ...
DELETE FROM outbox WHERE id = ANY($published_ids);
COMMIT;
```

The `UPDATE` must come before the `XADD`s. An idle worker receives a message the instant it's published, while this transaction is still open. Because the `UPDATE` already holds the job's row lock, the worker's claim waits for the `COMMIT` and then sees `queued`. Publishing first lets the worker see `retry_scheduled`, drop the message as stale, and leave the job `queued` with no message until the reconciler's stale sweep (`TestRetryPublishedToAnIdleWorker`).

If the relay crashes after `XADD` but before `COMMIT`, the message gets published twice. That's fine, because workers are idempotent (→ ADR-0003). `SKIP LOCKED` lets you run two relays safely.

**Reconciler** (every 30s). With more than one relay, only the one holding a Postgres advisory lock (`pg_try_advisory_lock`) reconciles.

- **Lost messages:** any job in `queued` whose `queued_at` is older than `RECONCILE_QUEUED_AFTER` and that has no outbox row gets a new outbox row. This protects against Redis losing data. The default is 15 minutes, and it **must exceed the worst expected low-lane wait**: otherwise jobs that are simply waiting behind a deep queue get duplicated, and the duplicates inflate `XLEN`, which admission control reads.
- **Redis restart:** the relay records Redis's `run_id` (`INFO server`). If it changes, Redis restarted and may have lost stream data, so the reconciler re-enqueues *every* `queued` job immediately instead of waiting out the threshold. Duplicates are harmless.
- **Abandoned leases:** any job in `running` whose lease expired more than 10 minutes ago, and that nobody reclaimed, gets re-enqueued. If it has `cancel_requested = true`, it is set to `cancelled` instead: its open attempt is closed as `lease_lost` (see §4.3) and `inflight` is decremented. Without this, a cancelled job whose worker died would be re-enqueued and skipped forever, and would never reach a terminal state.
- **Counter resync** (after the abandoned-lease step, which also releases the slots of the jobs it fails or cancels): read the existing `inflight:*` counters (`SCAN`, `MGET`), *then* count each tenant's jobs in `queued`, `retry_scheduled` or `running` in Postgres (`InFlightCounts`, one `GROUP BY`), and fix every counter that differs: `SET` it to the count, or `DEL` it when the tenant has nothing in flight, but only if it still holds the value read before the count (one Lua compare-and-set over all of them). Each correction is logged with the old and new value, since drift means something died between a commit and its release.
  - Admissions and releases keep happening while this runs. Reading first and writing only unchanged counters means a release that lands after the count is never undone. A blind `SET` would put back a slot for a job that just finished, leaving the counter one high, with nothing left to release it, until the next cycle. The `priority` load test caught exactly that (`TestResyncKeepsChangesMadeWhileCounting`). A counter that changed is skipped and fixed next cycle.
  - What remains: a job admitted (`INCR`) before the read but committed after the count is missing from the new value until the next cycle, so the tenant can briefly run one job over its limit. Releases never take the counter below 0, so this lasts only while that tenant has jobs in flight.

### 4.3 Worker

The pool has N goroutines sharing one fetch loop.

**Fetching with priority (→ ADR-0004):** use weighted round-robin. Out of every 5 fetches, 4 prefer `gen:q:high` and 1 prefers `gen:q:low`. A fetch is:

1. A non-blocking `XREADGROUP GROUP workers <me> COUNT 1 STREAMS <preferred> >`.
2. If that's empty, the same on the other lane.
3. If both are empty, one blocking `XREADGROUP ... COUNT 1 BLOCK 2000 STREAMS gen:q:high gen:q:low > >`. `COUNT` applies per stream, so this can return one message from each lane; hand both to the pool.

Blocking on the preferred lane alone would make the other lane wait up to 2s per fetch whenever the preferred one is empty. This way paid traffic wins, but free traffic always moves.

**Claiming (where idempotency happens).** In one transaction, lock the row and decide what the message means:

```sql
SELECT status, attempts, max_attempts, cancel_requested, lease_owner, lease_expires_at
  FROM generations WHERE id = $1 FOR UPDATE;
```

| Row state | Action |
|---|---|
| `queued` | **Claim** (below) |
| `running`, lease expired, not cancelled, `attempts < max_attempts` | Close the open attempt as `lease_lost`, then **claim** |
| `running`, lease expired, `attempts ≥ max_attempts` | Close the open attempt as `lease_lost`; `status=failed`, `last_error='attempts exhausted (lease lost)'` → after commit: `XADD gen:q:dead`, `XACK`/`XDEL`, `DECR inflight`, publish `done` |
| `running`, lease expired, `cancel_requested` | Close the open attempt as `lease_lost`; `status=cancelled` → after commit: `XACK`/`XDEL`, `DECR inflight`, publish `done` |
| `running`, lease still valid | **Do nothing.** Another worker is running it. Leave the message pending: `XACK` is per group, not per consumer, so the lease holder acks it when it finishes |
| `retry_scheduled`, `succeeded`, `failed`, `cancelled` | Stale or duplicate message: `XACK` + `XDEL` |

The `attempts ≥ max_attempts` row is what stops a **poison job**, one that kills its worker on every attempt (an OOM, say), from being reclaimed forever.

Claim:

```sql
UPDATE generations
   SET status = 'running', attempts = attempts + 1, lease_owner = $worker,
       lease_expires_at = now() + interval '30 seconds',
       started_at = COALESCE(started_at, now())
 WHERE id = $1
RETURNING attempts, model, prompt, params, lane;

INSERT INTO generation_attempts (generation_id, attempt, worker_id, started_at)
VALUES ($1, $attempts, $worker, now());
```

The attempt row is written **at claim time**, so a worker that crashes still leaves a record. To close the attempt a crashed worker left open, set `outcome='lease_lost'`, `finished_at = lease_expires_at − 30s` (the last heartbeat), `gpu_ms = finished_at − started_at`, and `gpu_ms_estimated = true`, then add that `gpu_ms` to `gpu_ms_total`. GPU time lost to crashes is counted as waste, under-counted by at most one heartbeat interval.

**Running:**
- Start a **lease heartbeat** goroutine. Every 10s it runs:
  ```sql
  UPDATE generations SET lease_expires_at = now() + interval '30 seconds'
   WHERE id = $1 AND lease_owner = $worker AND status = 'running'
  RETURNING cancel_requested;
  ```
  - 0 rows: the lease is lost. Cancel the job context; the outcome is handled by the fencing rule below.
  - `cancel_requested = true`: cancel the job context. This is the fallback for a missed `gen:cancel` message, because Pub/Sub silently drops messages while a subscriber is disconnected.
  - Then `XCLAIM gen:q:{lane} workers <me> 0 <msg-id> JUSTID` to reset the message's idle time. Without this, any job running longer than the 60s `XAUTOCLAIM` threshold gets picked up by another worker while it is still running.
- Wrap the job in `context.WithTimeout(ctx, modelTimeout)`, and also cancel it when a `gen:cancel` message names this job.
- Call `provider.Generate(ctx, req, onProgress)`. `onProgress` publishes to `gen:events:{id}`.

**Outcomes:**

| Outcome | Action (one fenced Postgres transaction, then Redis) |
|---|---|
| Success | Upload to `outputs/{id}.{ext}` (deterministic key, so a re-run overwrites instead of duplicating) → `status=succeeded`, `output_key`, `finished_at`, add `gpu_ms` → `XACK`/`XDEL`, `DECR inflight`, publish `done` |
| Transient error / timeout, attempts left | `status=retry_scheduled`, `last_error`, insert outbox row with `available_at = now() + backoff(attempt)` → `XACK`/`XDEL` |
| Permanent error or attempts exhausted | `status=failed` → `XADD gen:q:dead` → `XACK`/`XDEL`, `DECR inflight`, publish `done` |
| Cancelled | `status=cancelled` → `XACK`/`XDEL`, `DECR inflight` |

Every outcome also closes this attempt's `generation_attempts` row with its `outcome` and measured `gpu_ms`. **Wasted GPU time** is the sum of `gpu_ms` on attempts whose outcome isn't `succeeded`.

**Fencing:** the `generations` update in every outcome includes `WHERE id = $1 AND lease_owner = $worker AND status = 'running'`. If it affects 0 rows, this worker lost its lease (a long GC pause, a network partition) and another worker now owns the job. In that case:
- Roll back the status change.
- Don't touch `inflight` and don't `XACK`; the new owner does both.
- Don't publish `done`.
- Record the attempt as `lease_lost` with its measured `gpu_ms`. If the new owner already closed the row with an estimate, replace the estimate and adjust `gpu_ms_total` by the difference.

An output this worker already uploaded is harmless: the key is deterministic, so the new owner's upload overwrites it.

**Backoff** (full jitter): `sleep = rand(0, min(60s, 1s × 2^attempt))`. Full jitter spreads retries out instead of having every failed job retry at the same moment (thundering herd); rationale in ADR-0006.

**Crash recovery:** every 15s, `XAUTOCLAIM gen:q:{lane} workers <me> 60000 0-0` takes over messages that have been pending for over 60s. Because live workers reset idle time on every heartbeat, these are messages whose worker has died. The claim table above decides what each one means.

**Graceful shutdown:** on `SIGTERM` (`signal.NotifyContext`), stop fetching, let in-flight jobs finish for up to 30s, then cancel them. Their leases expire and another worker reclaims them.

### 4.4 Cancellation

`DELETE /v1/generations/{id}` (`Store.Cancel`) locks the row, the same lock the claim takes, and decides in one transaction:

```sql
SELECT status, lease_expires_at < now() AS lease_expired
  FROM generations WHERE id = $1 AND tenant_id = $2 FOR UPDATE;
```

| Row state | Action | Response |
|---|---|---|
| `queued`, `retry_scheduled` | `status=cancelled`, `cancel_requested=true`, delete its outbox row (an unpublished job or a scheduled retry) | `200` |
| `running`, lease expired (dead worker) | Close the open attempt as `lease_lost` (§4.3), then as above | `200` |
| `running`, lease live | `cancel_requested=true`; after commit `PUBLISH gen:cancel {id}` | `202` |
| `succeeded`, `failed`, `cancelled` | nothing | `409 already_terminal` |
| no row (unknown, or another tenant's) | nothing | `404` |

A stream message already published for a cancelled job hits a terminal row at claim time and is acked unrun. After a `200` the API will also `DECR inflight` (with admission control) and publish `done` (with SSE).

**Stopping a running job within 1s.** Each worker process subscribes to `gen:cancel` before it takes any job, and keeps a map from job ID to that job's cancel function. A worker registers the job in the map *before* its claim. If it registered after, a `DELETE` landing between the claim's commit and the registration would publish a signal nobody was listening for. A matching message cancels the job's context with the cause `cancel requested`. The provider returns, and the worker records the attempt as `cancelled` through the usual fenced write. Pub/Sub silently drops messages while a subscriber is disconnected, so the heartbeat's `RETURNING cancel_requested` is the fallback: it stops the job within `LeaseTTL/3` (10s).

**Why cancel and claim can't race:** both take `FOR UPDATE` on the row, so one waits for the other and then sees its result. Either the cancel goes first and the claim finds `cancelled` (stale), or the claim goes first and the cancel finds `running` and only sets `cancel_requested`. Without the lock, the cancel could read `queued`, the claim could start the job, and the cancel's update would then mark it cancelled while a worker was still running it (`TestConcurrentCancelAndClaim`).

### 4.5 SSE

`GET /v1/generations/{id}/events` (`internal/api/sse.go`):
1. `SUBSCRIBE gen:events:{id}` and wait for Redis to confirm it.
2. Read the job from Postgres and send it as a `snapshot` event (the `GET` body), so a late subscriber starts from the real state. If it is already terminal, send `done` and close.
3. Forward the job's events as `status`, `progress` and `done`; close after `done`.
4. Send a `: ping` comment every 15s. Close when the client disconnects (`r.Context().Done()`) or the server shuts down (`srv.Shutdown` waits for open requests, and a stream never ends by itself).

The subscribe comes **before** the read. The other order loses events: a job that finishes between the read and the subscribe publishes its `done` to nobody, and the client waits forever (`TestStreamSubscribesBeforeReading`). In this order an event can at worst arrive twice, once in the snapshot and once as an event, which is harmless.

```
event: snapshot
data: {"id":"…","status":"running","attempts":1,…}

event: progress
data: {"type":"progress","pct":40}

event: status
data: {"type":"status","status":"retry_scheduled","attempt":1,"error":"…"}

event: done
data: {"type":"done","status":"succeeded"}
```

Who publishes: the worker (`running` on claim, `progress`, `retry_scheduled` or `done` after the outcome commits), the API (`done` on a `200` cancel) and the reconciler (`done` or `queued` for a recovered job). Events are best effort and published after the Postgres commit; a failed publish is only logged, because the snapshot is the source of truth.

Pub/Sub means it works whichever API instance the client is connected to. Each stream holds one Redis connection while it is open; for many thousands of watchers per instance, one `PSUBSCRIBE gen:events:*` fanned out in-process would use one connection instead. If Redis is down the endpoint returns `503 unavailable` and the client polls `GET`.

---

## 5. Provider interface

```go
package provider

type Request struct {
    GenerationID string
    Model        string
    Prompt       string
    Params       map[string]any
}

type Result struct {
    Data        io.Reader
    ContentType string        // image/png, video/mp4
    GPUTime     time.Duration // what we'd be billed for
}

var (
    ErrTransient = errors.New("transient")  // timeouts, 429, 5xx, OOM → retry
    ErrPermanent = errors.New("permanent")  // invalid params, content policy → don't retry
)

type Provider interface {
    Generate(ctx context.Context, req Request, progress func(pct int)) (Result, error)
}
```

Wrap errors with `fmt.Errorf("replicate 503: %w", ErrTransient)` and classify with `errors.Is`.

### Mock GPU provider

It must honour `ctx` (return promptly when cancelled) and produce a **real PNG** (e.g. a gradient whose colours come from a hash of the prompt), so the end-to-end flow is real.

| Model | Latency | Transient fail | Permanent fail | Progress events |
|---|---|---|---|---|
| `mock-image-fast` | 1–2 s | 3% | 0.5% | no |
| `mock-image-hq` | 4–8 s | 5% | 0.5% | no |
| `mock-video-5s` | 15–30 s | 8% | 1% | every 10% |

Make the latency and failure rates configurable via env so the load tests can turn them up. Convert GPU time to money with an illustrative, configurable `$ per GPU-second` per model. Also add a "slow" profile (e.g. 90 s) so tests cover jobs that run past the 60 s `XAUTOCLAIM` threshold.

---

## 6. API contract

**Auth:** `Authorization: Bearer <key>`. **Errors** always use this shape: `{"error": {"code": "queue_full", "message": "...", "retry_after_s": 12}}`.

### `POST /v1/generations`

Headers: `Idempotency-Key` (required, ≤ 255 chars).

```json
{ "model": "mock-image-fast", "prompt": "a lighthouse at dusk", "params": { "width": 1024, "height": 1024 } }
```

| Code | When |
|---|---|
| `202` | New job created |
| `200` | Idempotent replay (same key + same body) |
| `400` | Validation error / missing `Idempotency-Key` |
| `401` | Bad key |
| `409` | `idempotency_key_reused` (same key, different body) |
| `429` | `rate_limited` / `tenant_concurrency` / `queue_full`, plus a `Retry-After` header |
| `503` | Not ready (Postgres or Redis down) |

### `GET /v1/generations/{id}`

```json
{
  "id": "...", "status": "succeeded", "model": "mock-image-fast", "lane": "high",
  "attempts": 2, "created_at": "...", "started_at": "...", "finished_at": "...",
  "output_url": "http://localhost:9000/genqueue-outputs/outputs/...png?X-Amz-...",
  "cost": { "gpu_seconds": 3.4, "wasted_gpu_seconds": 1.1, "usd": 0.0020 },
  "last_error": null
}
```

`output_url` is a presigned link valid for 15 minutes. A tenant can only see its own jobs; return `404`, not `403`, for other tenants' jobs.

### `DELETE /v1/generations/{id}`

| Code | When |
|---|---|
| `200` | Cancelled immediately (was queued, retry-scheduled, or running on a dead worker) |
| `202` | Cancel requested; the running worker will stop it |
| `404` | Unknown job, or another tenant's |
| `409` | `already_terminal` |

Details in §4.4. `GET /v1/generations/{id}/events`: see §4.5.

### Ops

`GET /healthz` (process alive), `GET /readyz` (Postgres and Redis reachable), `GET /metrics`.

`POST /admin/dlq/replay?limit=N` (`Authorization: Bearer <ADMIN_API_KEY>`; default 100, at most 1000) re-enqueues DLQ entries, oldest first. Without `ADMIN_API_KEY` the `/admin` routes don't exist (404). For each entry (package `dlq`), in a single transaction:
- `UPDATE generations SET status='queued', max_attempts=attempts+4, cancel_requested=false, queued_at=now(), finished_at=NULL WHERE id=$1 AND status='failed'`
- insert an outbox row.

After the commit, `INCR inflight:{tenant}` without enforcing `max_in_flight` (the job was admitted once already), then `XDEL` the DLQ entry. An entry whose job is no longer `failed` (already replayed) is deleted without replaying, so a replay is safe to repeat and to run twice at once; the `status='failed'` condition makes sure each job is replayed once. `last_error`, `gpu_ms_total` and old attempt rows are kept for history.

`attempts` is not reset: attempt numbers key `generation_attempts` and fence workers, so they only go up; a reset would make the next claim collide with attempt 1's row. The job gets 4 more attempts by raising `max_attempts` instead. Since backoff grows with the attempt number, a replayed job's retries start with longer waits (still capped at 60s).

The response says what happened: `{"replayed": [ids], "skipped": n, "remaining": n}`. Call again while `remaining > 0`.

---

## 7. Observability

### Metrics (Prometheus)

| Metric | Type | Labels |
|---|---|---|
| `genqueue_http_request_duration_seconds` | histogram | route, method, code |
| `genqueue_jobs_admitted_total` | counter | lane, model |
| `genqueue_jobs_rejected_total` | counter | reason |
| `genqueue_queue_depth` | gauge | lane |
| `genqueue_job_wait_seconds` | histogram | lane (`queued_at` → claimed) |
| `genqueue_job_run_seconds` | histogram | model, outcome |
| `genqueue_job_e2e_seconds` | histogram | lane, model |
| `genqueue_retries_total` | counter | model, reason |
| `genqueue_dlq_total` | counter | model, reason |
| `genqueue_gpu_seconds_total` | counter | model, tenant_tier, outcome |
| `genqueue_workers_busy` | gauge | none |
| `genqueue_outbox_lag_seconds` | gauge | none (age of oldest due outbox row) |
| `genqueue_lease_lost_total` | counter | model |
| `genqueue_reconciler_reenqueued_total` | counter | reason (lost_message, redis_restart, abandoned_lease) |

Keep `tenant_id` **out** of labels to avoid cardinality blow-ups; use the tier instead. The `route` label is the chi pattern (`/v1/generations/{id}`), never the raw path, for the same reason (`TestMetricsUseRoutePatterns`).

Where they come from (all defined in `internal/telemetry/metrics.go`):
- **API** (`GET /metrics` on `HTTP_ADDR`): HTTP latency, admitted and rejected jobs.
- **Worker** (`WORKER_METRICS_ADDR`, default `:9091`): wait, run and end-to-end times, retries, DLQ, GPU seconds, busy workers, lost leases. Wait and age are computed by Postgres in the claim's `RETURNING` (`now() - queued_at`), so worker clocks don't matter. A job reclaimed from a dead worker has no wait sample: its `queued_at` predates its earlier attempt. End-to-end is observed for succeeded jobs only.
- **Relay** (`RELAY_METRICS_ADDR`, default `:9092`): reconciler counts, plus queue depth (`XLEN`) and outbox lag, which are read when Prometheus scrapes instead of on a timer. With no scrape there are no extra Redis commands, which matters on a per-command-billed Redis. Only the relay reports them, since every process would see the same values.

`genqueue_gpu_seconds_total` counts each attempt's GPU time once, matching `gpu_ms_total`: a claim (or the reconciler) that closes a dead worker's attempt adds its estimate under `outcome="lease_lost"`, and if that worker was only paused and reports later, it adds just the difference between its measurement and the estimate (`store.LostAttempt`). GPU time estimated by a `DELETE` of a dead worker's job is in Postgres but not in this counter.

### Tracing

Start a span in the API, store `traceparent` in the outbox row (`outbox.traceparent`) and the stream message, and continue the trace in the relay and worker. One trace should show the full journey: HTTP → DB insert → outbox wait → queue wait → provider call → upload.

```
POST /v1/generations                 api
├── store.create_generation
├── outbox.wait                      relay: available_at → publish
└── queue.publish
    ├── queue.wait                   worker: enqueued_at → read
    └── job.handle                   one per attempt
        ├── store.claim
        ├── provider.generate
        ├── storage.put
        ├── store.finish
        ├── outbox.wait              a retry: its outbox row carries this attempt's traceparent
        └── queue.publish → queue.wait, job.handle (attempt 2) …
```

The two wait spans are drawn after the fact: they start at a recorded time (`available_at` from Postgres, `enqueued_at` from the relay) and end when the wait ends, so the waits show up as bars in the trace. `TestOneTraceFromSubmitToFinish` checks a job that fails once lands, both attempts included, in the submitter's trace.

Setup (`internal/telemetry/tracing.go`): OTLP over HTTP to `OTEL_EXPORTER_OTLP_ENDPOINT` (Jaeger locally, Grafana Cloud hosted, with `OTEL_EXPORTER_OTLP_HEADERS`); empty turns tracing off. The services report as `genqueue-api`, `genqueue-relay` and `genqueue-worker`. Every new trace is sampled (`ParentBased(AlwaysSample)`); at real volume you would sample a fraction. A client's `traceparent` header is continued, and every response carries `X-Trace-Id`. `/metrics`, `/healthz` and `/readyz` are not traced, or Prometheus alone would add a trace every 15s. A job re-enqueued by the reconciler or the DLQ replay has no traceparent and starts a new trace.

### Logs

Use `slog` JSON with `generation_id`, `tenant_id`, `attempt`, `worker_id` and `trace_id` on every line. The logger adds `trace_id` and `span_id` to any line logged with a context that holds a span (`InfoContext`, `LogAttrs`); the worker also puts `trace_id` on its per-job logger, so every line about a job links to its trace.

### Profiling

`PPROF_ADDR` (off when empty) serves `net/http/pprof` on its own listener, never on the API's or the metrics port (`TestProfilesOnlyOnThePprofPort`): profiles expose internals, so bind it to localhost. Profile one binary at a time under load, e.g. `PPROF_ADDR=localhost:6060 make run-api`, then `go tool pprof -http=: 'http://localhost:6060/debug/pprof/profile?seconds=20'`.

**What a profile of the API's hot path found** (`POST /v1/generations`, the `make bench` profile, Apple M1):
- At 35 accepted jobs/s the API used 3% of one core: about 0.9 ms of CPU per job. An accepted job costs five Postgres round trips (the idempotency lookup, then `BEGIN`, the two `INSERT`s, `COMMIT`) and three Redis calls (rate limit, backlog, tenant slot).
- Replays (`idempotency.js`, ~4,000 requests/s) used 0.6 of a core: about 150 µs per request. 47% of the samples were socket syscalls and about 25% the scheduler parking and waking goroutines around them; JSON, routing, hashing and logging together were under 5%. Of the handler's own time, 90% was its single Postgres round trip.
- So the API is bound by round trips, not CPU, and is far from being the bottleneck: the GPUs are (about 40 jobs/s in the bench profile). If it ever mattered, the job and its outbox row could go in one statement (`WITH g AS (INSERT … RETURNING id) INSERT INTO outbox …`), which drops `BEGIN`, `COMMIT` and a round trip (five to two), and API instances scale horizontally since they share nothing but Postgres and Redis.

---

## 8. Testing

- **Unit:** backoff bounds, canonical request hashing, error classification, the Retry-After calculation (including zero throughput), the lane weighting ratio, the claim decision table.
- **Integration** (`make test`: the compose stack's Postgres and Redis, using a separate `genqueue_test` database and Redis DB 1; skipped when `TEST_DATABASE_URL` / `TEST_REDIS_URL` are unset, and failed instead when `CI` is set; `make check` adds gofmt, `go vet` and staticcheck):
  - the idempotency race: fire 20 identical POSTs concurrently and expect exactly 1 job and `inflight = 1`
  - the tenant concurrency race: fire `max_in_flight + 10` distinct POSTs concurrently and expect exactly `max_in_flight` admitted
  - the claim under concurrent workers
  - outbox → stream → worker end to end
  - a slow job (> 60s) is never picked up by a second worker
  - lease fencing: pause a worker past its lease, let another reclaim and finish, and check that the stale worker's result write is rejected and GPU time isn't counted twice
  - a poison job (worker killed on every attempt) ends `failed` in the DLQ after `max_attempts`
  - cancelling a running job whose worker is dead ends `cancelled`
- **Always run** `go test -race ./...`.
- **Chaos script** (`make chaos`): `docker kill` a worker mid-job, restart Redis, pause Postgres for 10s. Record the outcome of each in the README.

### Load tests (k6)

| Script | What it proves |
|---|---|
| `steady.js` | Throughput and latency at a sustainable rate |
| `burst.js` | Backpressure: 429s appear, p95 for accepted jobs stays bounded, nothing is lost |
| `priority.js` | Pro p95 wait stays low while free traffic floods the system; free jobs still complete |
| `flaky.js` | 20% transient failures: retries succeed, wasted GPU-seconds are reported |
| `idempotency.js` | Duplicate submissions never create duplicate jobs |
| `steady.js` again, as `crash` | Two workers, one `SIGKILL`ed 20s in: every job it held is reclaimed and finishes, and how long that takes |

`make bench` (`cmd/bench`) runs them all and writes `docs/benchmarks.md`. It needs only the compose stack (`make up && make migrate`) and nothing on `:8080`: for each scenario it builds and starts its own relay, worker(s) and api with a fixed profile (16 jobs at once on the mock image model at ¼ latency, about 40 jobs/s of capacity; tracing off), so the numbers don't depend on `.env`, and a scenario can change the worker (a flakier provider, a second worker to kill). k6 runs in Docker (`grafana/k6`), reaching the api at `host.docker.internal`. The scripts use two bench tenants (`bench-pro`, `bench-free`) whose rate and concurrency limits are high enough that only the backlog cap turns work away.

Every job a run creates has an `Idempotency-Key` starting with the run ID, so after the system drains the numbers come from Postgres rather than client timings: wait is created → first attempt started, end-to-end is created → finished, and p50/p95 are `percentile_cont` per lane. k6's summary says what clients were told (202, 200 replay, 409, and each 429 reason). Each scenario then runs the `make verify` checks; a report with a `FAIL` is not a result. `make bench ONLY=steady,burst` runs some; service logs and k6 summaries go to `loadtest/results/` (gitignored).

After each run, `make verify` (`cmd/verify`, `internal/verify`) waits up to `WAIT` (default 60s) for in-flight jobs to drain, then checks the invariants with SQL and Redis, printing `PASS`/`FAIL` per line and exiting 1 on any failure:
- **every admitted job ends in a terminal state**
- no `generation_attempts` row is left with `outcome IS NULL`
- the outbox is empty, and both lanes hold no entries and nothing pending
- once the system is idle, `inflight:{tenant}` matches the Postgres count for every tenant
- every job's `gpu_ms_total` equals the sum of its attempts' `gpu_ms` (nothing double-counted or dropped by fencing, estimates or replays)

Run it with the relay and a worker still up: draining needs them. (`make bench` does this itself.)

---

## 9. Milestones

### M1: API + Postgres
- **Build:** local docker-compose stack (Postgres, Redis) and Makefile, chi router, env config (`.env.example`), slog, migrations + seed into the `genqueue` schema, Postgres and Redis checks in `/readyz`, auth middleware, `POST`/`GET`, idempotency with the race handled.
- **Done when:** the same key returns the same job, a different body gives 409, and the concurrent-duplicate test produces exactly 1 row.

### M2: Outbox → Streams → Worker
- **Build:** relay with `SKIP LOCKED`, stream publish/consume, the claim transaction and decision table, attempt rows at claim time, lease heartbeat (with `XCLAIM` idle reset), fenced outcome writes, mock provider producing a real PNG, RustFS added to the compose stack, S3 upload, presigned URLs, `XAUTOCLAIM`, reconciler.
- **Done when:** a job goes from `queued` to `succeeded` with a viewable image; `docker kill`ing a worker mid-job leads another worker to finish it after the lease expires, with the lost attempt's GPU time recorded; a job running longer than 60s is never run twice.

### M3: Reliability + fairness
- **Build:** error classification, full-jitter backoff via outbox `available_at`, DLQ + replay, cancellation (queued, running, and dead-worker), priority lanes, token-bucket rate limit (Lua), atomic admission control with `Retry-After`, in-flight counter resync, graceful shutdown.
- **Done when:** a flaky provider still produces results, permanent failures and poison jobs land in the DLQ, cancelling a running video job stops it within 1s, and a burst gets 429s instead of growing latency.

### M4: Observability + proof
- **Build:** metrics, Grafana dashboard JSON, OTel tracing end to end, SSE, all k6 scripts, `make verify`, Prometheus, Grafana and Jaeger added to the compose stack, the benchmarks table filled in (with hardware stated), ADRs 0001–0006, an architecture screenshot.
- **Done when:** someone can clone the repo, run `make up && make migrate && make bench`, and reproduce your numbers (`make bench` starts its own api, relay and workers).

### M5: Agent layer + polish
- **Build:** TypeScript MCP server with the tools `create_generation`, `get_generation`, `cancel_generation` and `list_generations`; one real provider adapter (Replicate or fal) behind a flag; HMAC-signed webhooks with retries; a hosted live demo on Supabase, Upstash, R2 and Grafana Cloud (see [Hosted deployment](#hosted-deployment-m5)); a 2-minute demo video.
- **Stretch:** Kubernetes manifests + KEDA autoscaling workers on stream lag.
- **Done when:** Claude Desktop (or any MCP client) can generate an image through genqueue and watch it complete.

---

## 10. Decision records

Each ADR covers Context → Decision → Alternatives considered → Consequences.

| ADR | The question it answers |
|---|---|
| 0001 | Why Postgres as the source of truth and Redis Streams as transport, rather than RabbitMQ, Kafka, SQS or Postgres-only (`SKIP LOCKED` queue)? At what scale would you switch? |
| 0002 | Why a transactional outbox? What exactly goes wrong with dual writes? |
| 0003 | Why at-least-once delivery plus idempotent processing (with lease fencing) rather than trying for exactly-once? |
| 0004 | How do the priority lanes avoid starvation? Why weighted round-robin and not strict priority? |
| 0005 | Why reject work (429) rather than queue everything? How is `Retry-After` computed, and what are its limits? |
| 0006 | Why durable delayed retries through the outbox rather than `time.Sleep` in the worker or a Redis ZSET? Why full jitter? |
