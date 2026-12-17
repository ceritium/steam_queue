# 1. Sweeping the concurrency keys

2026-12-17. Accepted.

## Context

`steam_queue_keys` has a row for each concurrency key, with its limit. Two things need maintenance:

- **Idle keys.** Nobody deletes the row when the last job of a key ends. With a different key for almost every job (`key: ->(order) { order.id }`) they pile up.
- **Stuck keys.** Nothing polls the blocked jobs: the job that ends hands its slot over to the next one. If that fails, the key has a free slot and jobs waiting for it. It can happen if:
  1. The app had the next job locked at that moment, e.g. to change its priority. The job that ends skips it, as waiting would hold the key and could deadlock. The key is marked with `recount`.
  2. A job with a slot was deleted with `delete_all` or SQL. `destroy` doesn't allow it. Nothing marks the key.

Each worker used to check all the keys in one query, in each heartbeat (10 s), and to delete at most 1,000. With more than about 100 new keys per second per worker they grew without limit. With a million, the query took 10 s of every 10, and the worker hardly claimed any jobs.

A million keys isn't that unusual: it only takes a million jobs waiting, each with its own.

## Decision

- **In each heartbeat**, `steam_queue_reap` fills the keys marked with `recount`. A partial index has only those, which are almost always none.
- **Every 10 minutes**, each worker goes through all the keys with `steam_queue_sweep_keys`, 1,000 at a time. It deletes the idle ones, and fills the ones stuck without a mark. After each 1,000 it rests for 10 times what they took, so it never takes more than about a tenth of the worker's time.

A key is only deleted if no job has one of its slots or waits for one, which is checked again with the key locked. So sweeping can't make a limit be exceeded.

## Consequences

With a million keys in use, the part of the heartbeat takes 0.1 ms, and a round 22 s of work spread over about 4 minutes.

- Idle keys stay for 10 minutes or more. A million take up 140 MB.
- If someone deletes a job that has a slot with SQL, the ones waiting for it can wait for about 10 minutes, unless another job of the key ends before.
- Every worker does its own rounds. That's redundant, but needs no coordination.

## Alternatives

- **An expiry date in each key**, like Solid Queue. Finding what to delete is immediate, but it's another write to the key and its index for each job, and a job that outlasts it lets others exceed the limit.
- **A row per job instead of per key**, like GoodJob. It leaves nothing to sweep, but the jobs running have to be counted before each one starts.
- **Deleting the key when its last job ends.** More work for every job.
- **Sharing a round among the workers.** Faster, but needs coordination, and the time of a round hardly matters.
- **A trigger when a job is deleted.** It would hand the slot over at once, but that's more code for something that hardly ever happens.
- **Letting the app choose or extend the strategy.** The table would become a public API, and a mistake in the order of the locks or in what's deleted loses slots or exceeds limits. If this one isn't enough, it can be changed in a migration without the app noticing.
