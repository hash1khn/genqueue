# Coding standards

Read by the reviewer. Mechanical rules (formatting, vet, staticcheck, tests) are
enforced by `make check`; this file holds the judgement calls it cannot make.

## Guards go red

A **guard** is code that keeps the system correct under concurrency or failure:
a row lock (`FOR UPDATE`), `SKIP LOCKED`, a lease or fencing predicate
(`WHERE lease_owner = …`), an idempotency constraint, an advisory lock, the
heartbeat's `XCLAIM` idle reset.

- Every guard a diff adds or changes has a test that goes **red** when the guard
  is removed. The diff or its description names that test and says the guard was
  removed and the test failed.
- Race tests widen the window on purpose (a held row lock, scaled timings, a
  start barrier) so the race happens on every run, not by luck.
- Lease and timeout decisions compare against Postgres `now()`, never the
  worker's clock: the database is the one clock every worker shares.

## Test goroutines

`t.Fatal` and `t.FailNow` run only on the test's own goroutine. Code reachable
from a worker goroutine, a fake's callback or a `wg.Go` body reports with
`t.Errorf` and returns.

## Docs in step

A diff that changes infrastructure, a `make` target, an environment variable,
the API surface or a milestone's status updates `README.md` and
`docs/ARCHITECTURE.md` in the same commit. When something is renamed or
replaced, grep both docs for the old name.
