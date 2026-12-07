# ADR-0002: Transactional outbox instead of dual writes

**Status:** accepted

## Context

Accepting a job means two writes: the job row in Postgres (ADR-0001) and a message in a Redis stream so a worker picks it up. The two stores share no transaction. Every ordering of two independent writes has a failure window:

- **Postgres, then `XADD`:** the API commits the job and dies (or Redis is down, or the network blips) before the `XADD`. The client got `202`; the job sits in `queued` forever. Nothing errors, so nothing alerts.
- **`XADD`, then Postgres:** a worker can receive the message before the row exists, or the insert fails (idempotency race, constraint, timeout) and a message points at a job that never existed.
- **Retrying the `XADD` in the request:** shrinks the window but doesn't close it (the process can die between the attempts), and it makes the API's latency and availability depend on Redis.

Retries have the same problem: the worker commits `retry_scheduled` and must arrange for a message later (ADR-0006).

## Decision

The job and an `outbox` row commit **in the same Postgres transaction**. A separate relay process moves outbox rows into the streams:

```sql
SELECT … FROM outbox WHERE available_at <= now() ORDER BY available_at LIMIT 100 FOR UPDATE SKIP LOCKED;
UPDATE generations SET status = 'queued' … WHERE … status = 'retry_scheduled';
-- XADD each row
DELETE FROM outbox WHERE id = ANY(…);
COMMIT;
```

The outbox row carries the request's W3C `traceparent`, so the trace continues through the relay into the worker.

## Alternatives considered

- **Dual write with a sweeper.** Write Postgres then `XADD`, and periodically re-enqueue `queued` jobs that look stuck. This is the reconciler we already have, but as the *primary* path it means a lost message costs the sweep threshold (15 minutes here) of latency, and the threshold has to exceed the worst real queue wait or it duplicates healthy jobs.
- **Change data capture (Debezium, logical replication).** The same guarantee without an outbox table, but a Kafka Connect deployment or a replication-slot consumer to operate, and a slot that falls behind holds WAL on the primary. Worth it with many consumers of the same change stream; overkill for one.
- **`LISTEN/NOTIFY` in the transaction.** Notifications are transactional, but delivery isn't durable: a relay that is disconnected at commit time never sees them.

## Consequences

- An accepted job is never lost to a crash between writes. The API also keeps accepting jobs while Redis is down: they wait in the outbox (`genqueue_outbox_lag_seconds` shows how long).
- The relay can crash after `XADD` but before `COMMIT`, which publishes the row again. That makes delivery at-least-once, which the workers handle anyway (ADR-0003).
- `SKIP LOCKED` lets two relays run without coordination; each row goes to one of them (`TestConcurrentRelaysPublishEachRowOnce`).
- One more hop: about 100 ms of polling latency, plus a table that churns (insert, delete). Vacuum keeps up at these rates.
- **When it would change:** if the polling delay mattered (it's small next to a generation's seconds), switch the relay to `LISTEN/NOTIFY` as a wake-up signal with polling as the fallback.
