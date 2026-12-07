# ADR-0005: Admission control instead of unbounded queues

**Status:** accepted

## Context

GPU capacity is fixed in the short term; demand isn't. If arrivals exceed capacity for long enough, a queue that accepts everything grows without bound. Every accepted job's wait grows with it, clients time out and resubmit (more load), jobs finish long after anyone wanted them, and the backlog keeps the system slow long after the burst ends. One tenant can also fill the queue and make every other tenant wait behind it.

A `202` is a promise. It's more honest to refuse work at the door, with a hint about when to come back, than to accept work we can't do in a useful time.

## Decision

Before creating a job the API runs, in order (after authentication and the idempotency check, so replays are free):

1. **Rate limit:** a token bucket per tenant (`429 rate_limited`), one Lua script on Redis's clock.
2. **Lane backlog:** if `XLEN gen:q:{lane}` ≥ the lane's cap (`QUEUE_MAX_BACKLOG_HIGH`/`_LOW`), reject with `429 queue_full` and `Retry-After = ceil(backlog / throughput)`, clamped to 1–120s. Throughput is the lane's acked outcomes per second over the last 30 complete seconds, counted by workers in per-second Redis keys; with no throughput (cold start, no workers) it's 120s.
3. **Tenant concurrency:** one Lua script does "if `inflight:{tenant}` ≥ `max_in_flight` reject, else `INCR`" (`429 tenant_concurrency`, `Retry-After: 5`). A separate `GET` then `INCR` let 21–36 of 50 concurrent requests through a limit of 5 in testing; the script lets through exactly 5.

The in-flight slot is released exactly once, by whoever makes the job's one terminal transition. The reconciler resyncs the counters from Postgres every cycle, so a crash between `INCR` and commit only skews a tenant's limit for one interval.

## Alternatives considered

- **Accept everything, autoscale workers.** Right in the long run, but GPUs take minutes to add, cost real money, and have quotas. Admission is still needed for the minutes before scaling catches up and for when it can't.
- **Drop the oldest jobs when full.** Breaks the `202` promise after the fact, and clients find out only by polling.
- **Block the request until there's room.** Ties up connections and moves the queue into the API's goroutines, where nobody can see it and it vanishes on restart.
- **A fixed `Retry-After`.** Easy but wrong in both directions: too short under a deep backlog (clients come straight back and get rejected again), too long when the queue is draining fast.

## Consequences

- Queue wait for accepted work stays bounded by roughly cap ÷ throughput, and work beyond that gets `429`s instead of an unbounded wait. `burst` in `docs/benchmarks.md` sends ~4× capacity for 30 seconds and shows both the rejections and the accepted jobs' wait.
- `Retry-After` is an estimate with known limits: it assumes the recent throughput continues, it ignores jobs ahead of you that will be retried, and it says nothing about the jobs other clients will submit meanwhile. It is a hint to spread retries, not a reservation.
- The backlog check reads `XLEN`, which counts entries not yet deleted: duplicate messages (reconciler re-enqueues) inflate it until they're processed and deleted.
- If Redis is down the backlog check is skipped and the tenant limit is counted in Postgres, approximately. The rate limiter fails open: it protects capacity, not correctness.
- **When it would change:** with autoscaling, the caps become the bound while capacity catches up, and `Retry-After` should account for capacity being added.
