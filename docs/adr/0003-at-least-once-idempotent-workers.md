# ADR-0003: At-least-once delivery and idempotent workers

**Status:** accepted

## Context

Messages get duplicated in several places by design: the relay can crash after `XADD` but before deleting the outbox row (ADR-0002), the reconciler re-enqueues every queued job after a Redis restart, `XAUTOCLAIM` hands a slow worker's message to another, and clients resubmit. Workers also die mid-job, and a worker paused by GC or a partition can come back still thinking it owns a job someone else has taken over.

Generation is expensive and has side effects: GPU time, an uploaded object, a webhook, the tenant's in-flight slot.

## Decision

Accept **at-least-once delivery** and make processing idempotent, with Postgres as the arbiter:

- **The claim decides what a message means.** One transaction locks the row (`FOR UPDATE`) and acts on its state: `queued` → claim; `running` with a live lease → leave it; `running` with an expired lease → close the dead attempt as `lease_lost` and reclaim (or fail the job when attempts are exhausted, so a poison job stops); terminal or `retry_scheduled` → stale, ack and drop. Ten workers claiming the same job at once run it once (`TestConcurrentClaimOnlyOneRuns`).
- **Leases with heartbeats.** The owner extends `lease_expires_at` every 10s and resets the message's idle time (`XCLAIM … JUSTID`), so a long job isn't stolen while alive.
- **Fenced writes.** Every outcome update is `WHERE lease_owner = $me AND status = 'running'`. Zero rows means this worker lost the lease: it rolls back, doesn't ack, doesn't release the tenant slot and doesn't publish `done`. The new owner does all of that once.
- **Deterministic output key** (`outputs/{id}.{ext}`): a re-run overwrites rather than duplicates.
- **An attempt row per claim**, written at claim time. A crash still leaves a record, and GPU time is counted once per attempt. A reclaimed attempt is closed with an estimate; if its worker reports later, the estimate is replaced and `gpu_ms_total` adjusted by the difference. `make verify` checks the totals after every load test.
- **Idempotency keys at the API.** `(tenant_id, idempotency_key)` is unique; a replay with the same body gets the original job (`200`), a different body gets `409`.

## Alternatives considered

- **At-most-once (ack before processing).** No duplicates, but a crash loses the job silently, and losing paid work is worse than repeating it.
- **"Exactly-once" through the broker** (Kafka transactions, SQS FIFO deduplication). These cover the broker's own read-process-write loop; our side effects are a Postgres row, an S3 object, Redis counters and an HTTP call, outside any broker transaction. The effect has to be made idempotent at the edge anyway, so the broker feature would add cost without removing the work.
- **A distributed lock (Redis `SET NX`, Redlock) around each job.** A lock without a fencing token doesn't stop a paused holder from writing after expiry. The Postgres lease *is* the fencing token, checked in the same statement as the write.

## Consequences

- A job can run more than once, and its GPU time is then paid more than once. That is counted as waste (attempts whose outcome isn't `succeeded`) and reported, not hidden: see `flaky` and `crash` in `docs/benchmarks.md`.
- Correctness tests are concurrency tests: concurrent claims, two relays, a killed worker, a paused worker reporting after reclaim, a cancel racing a claim.
- A worker killed mid-job delays its jobs by the lease (30s) plus the `XAUTOCLAIM` threshold (60s) at worst. **When it would change:** if that recovery time mattered more than heartbeat traffic, shorten both together. If side effects multiplied (charging a card, sending email), each would need its own idempotency key, as the output upload has.
