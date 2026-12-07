# ADR-0004: Priority lanes with weighted reads

**Status:** accepted

## Context

Tenants are `pro` or `free`. Under load, paying customers' jobs should start promptly even when free traffic floods the system, but free jobs must still complete: a queue that starves one class entirely turns a slow system into a broken one for those users, and starved jobs eventually trip the reconciler's stale threshold and get duplicated.

## Decision

- **Two streams**, `gen:q:high` (pro) and `gen:q:low` (free), chosen at submission from the tenant's tier and stored as the job's `lane`.
- **Weighted round-robin fetching:** out of every 5 fetches, 4 prefer high and 1 prefers low. A fetch tries its preferred lane without blocking, then the other lane, and only if both are empty blocks on both at once (`XREADGROUP … BLOCK 2000 STREAMS gen:q:high gen:q:low > >`).
- **Per-lane admission:** each lane has its own backlog cap, so a flood of free work fills the low lane's cap and gets `429`s without taking capacity from pro admissions (ADR-0005).

When both lanes have work, pro gets about 80% of the worker slots that free up and free about 20%. When one lane is empty, the other gets 100%: the weights only matter under contention.

## Alternatives considered

- **Strict priority** (always drain high first). Simple, and pro latency is the best it can be, but free work starves for as long as pro traffic keeps up, which under sustained load is unbounded.
- **One stream with a priority field.** Streams are append-only logs with no reordering, so workers would read past low-priority messages and need somewhere to park them. That rebuilds a priority queue badly.
- **A sorted set (`ZADD` by priority and time) as the queue.** Real priority ordering, but it loses consumer groups, pending lists and `XAUTOCLAIM`, which ADR-0003's crash recovery relies on.
- **Separate worker pools per lane.** Strong isolation, but capacity is stranded: idle pro workers can't help a backed-up free lane. GPUs are the expensive part, so stranding them is the costly failure.
- **Blocking on the preferred lane only.** Rejected in implementation: when the preferred lane is empty, the other lane waits out the whole block timeout (2s) on every fetch.

## Consequences

- Under contention free jobs see a much longer queue wait than pro jobs, but they keep moving. `priority` in `docs/benchmarks.md` measures both lanes' p95 wait with free traffic arriving faster than capacity.
- The weight is per fetch, not per GPU-second: a lane with longer jobs gets more GPU time than its share of fetches. With one model class that doesn't matter.
- More lanes would need a general weighted scheduler (deficit round-robin) rather than a 4:1 counter.
- **When it would change:** with many tenants of one tier, fairness *between tenants* in a lane would matter more than between lanes; per-tenant concurrency limits (ADR-0005) cover the worst case today, and per-tenant fair queuing would be the next step.
