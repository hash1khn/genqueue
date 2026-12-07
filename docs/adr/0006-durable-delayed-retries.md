# ADR-0006: Durable delayed retries via the outbox

**Status:** accepted

## Context

Providers fail transiently (timeouts, 5xx, capacity errors). A transient failure should be retried after a delay that grows with each attempt, so a struggling provider gets room to recover. Up to `max_attempts` (4) attempts, with delays up to a minute.

The retry has to survive what the rest of the system survives: the worker that scheduled it may be killed, Redis may restart, and the job may be cancelled while it waits. It must also free the worker slot while it waits: holding a GPU slot idle for a minute is the most expensive way to wait.

## Decision

A retry is just another outbox row, with a future `available_at`:

- In the same fenced transaction that records the failed attempt, the worker sets `status = 'retry_scheduled'` and inserts an outbox row with `available_at = now() + backoff(attempt)`, then acks the message.
- The relay ignores rows until `available_at` passes. When it publishes one, it sets the job back to `queued` *before* the `XADD`, under the row lock, so a worker can't see `retry_scheduled` and drop the message as stale (`TestRetryPublishedToAnIdleWorker`).
- Backoff is **full jitter**: `rand(0, min(60s, 1s × 2^attempt))`.
- Cancelling a `retry_scheduled` job deletes its outbox row in the same transaction.
- The retry's outbox row carries the trace context, so all of a job's attempts are one trace.

## Alternatives considered

- **`time.Sleep` in the worker, then try again.** Holds a worker slot (a GPU) idle for the whole delay, and the retry dies with the worker: a deploy or OOM in that minute loses the retry, and the lease logic has to tell "sleeping" from "stuck".
- **A Redis sorted set scored by due time,** plus a poller moving due entries to the stream. The usual pattern, but it's a second scheduler with its own crash windows (moving from the set to the stream is another dual write) and it's lost with Redis. The outbox already has transactional insert, a poller, and `SKIP LOCKED`.
- **Re-`XADD` immediately and let the worker skip until due.** Busy-loops messages through the stream, inflates `XLEN` (which admission reads), and burns fetches.
- **Exponential backoff without jitter.** Every job that failed in the same provider blip retries at the same moment, recreating the spike that caused it (thundering herd). Equal jitter keeps half the delay fixed; full jitter spreads retries most evenly and was the best in AWS's comparison for contended resources, at the cost of sometimes retrying almost immediately.

## Consequences

- A scheduled retry survives a worker crash, a relay crash and a Redis restart: it's a row in Postgres.
- A job waiting for a retry holds its tenant in-flight slot (it's not finished), but no worker.
- Retry precision is the relay's poll interval (~100 ms), plenty at these delays.
- Retries add outbox churn proportional to the failure rate. `flaky` in `docs/benchmarks.md` runs at about 20% transient failures and reports the GPU time the failed attempts wasted.
- **When it would change:** for delays of hours or days (scheduled jobs), the same table works but would want an index on `available_at` reads that skip far-future rows; for very high retry volume, a dedicated delay queue.
