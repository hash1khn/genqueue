# ADR-0001: Postgres as the source of truth, Redis Streams as transport

**Status:** accepted

## Context

genqueue takes generation jobs that run for seconds to minutes on a scarce resource (a GPU) and cost money per attempt. A client must be able to ask "what happened to my job?" at any time and get an answer that is true, after any crash. Workers must pick up new work within milliseconds, not on a polling interval. Jobs need per-job state that changes over their life: leases, attempt counts, cancellation, retry times, GPU time spent.

So the system needs two things that pull in different directions: a **durable, queryable record** of every job, and **low-latency fan-out** of work to a pool of workers with crash recovery.

## Decision

- **PostgreSQL holds the truth.** A job's status, lease, attempts and outcome live in `generations` and `generation_attempts`, and every state change is a Postgres transaction. The claim (`SELECT … FOR UPDATE`), the lease, and fenced writes (`WHERE lease_owner = $me`) are all decided there.
- **Redis Streams only carry messages saying "look at job X".** A message holds an id and a trace context, never state. Consumer groups give at-least-once delivery, per-consumer pending lists, and `XAUTOCLAIM` to take over a dead worker's messages.
- If Redis and Postgres disagree, Postgres wins: a stale or duplicate message is acked and dropped by the claim table (§4.3), and lost messages are recreated by the reconciler from Postgres (§4.2).

## Alternatives considered

- **Postgres only (a `SKIP LOCKED` queue table).** Simplest, with one store and transactional enqueue for free. Rejected for now because workers would have to poll (or rely on `LISTEN/NOTIFY`, which drops notifications while a listener is disconnected), and every fetch becomes a locking query on the hottest table. It would be the right choice for a smaller system, and it is the fallback if Redis ever became the operational problem. In this design Postgres already *can* rebuild the queue, so this is close to a configuration of the current one.
- **RabbitMQ.** Good per-message acks and delayed delivery via plugins. But it would be a second source of truth for "is this job pending?", it adds an Erlang broker to operate, and per-job cancellation and leases still need a database. Redis is already needed for rate limiting, admission counters and Pub/Sub, so Streams add no new infrastructure.
- **Kafka.** Its partition model is the wrong shape. A partition is consumed in order by one consumer, so one slow job holds up everything behind it, and per-job retry delays, cancellation and work-stealing from a dead consumer are awkward. We need neither its throughput (hundreds of jobs a second, not millions) nor its retention.
- **SQS.** Visibility timeouts are a lease, and delay queues cover retries. But it caps delays at 15 minutes, gives no consumer-side priority (it would take two queues and our own polling policy), ties local development to AWS or an emulator, and adds 10–50 ms per call.

## Consequences

- Two stores can disagree, so the design must define who wins (Postgres) and how to repair (the reconciler re-enqueues `queued` jobs without an outbox row after `RECONCILE_QUEUED_AFTER`, and every `queued` job at once when Redis's `run_id` changes).
- Redis can lose its whole dataset without losing a job; the cost is duplicate messages, which ADR-0003 makes harmless.
- Every claim takes a row lock in Postgres, so Postgres write throughput bounds job throughput. At the measured rates (see `docs/benchmarks.md`) that is far away. **When it would change:** at sustained thousands of claims a second, or if the job table's write load started to hurt the API's reads. Then move the lease to Redis with fencing tokens, or partition `generations` by tenant.
