# 2. Not remembering where the jobs of each key begin

2026-12-19. Accepted.

## Context

PostgreSQL can't clean up the rows of the finished jobs while an older transaction is open, such as a report or a `pg_dump`. Each time a job with a concurrency key ends, finding the next one means reading past those of the jobs of the same key that ended before. The longer the transaction, the more there are.

Until [bf340e2](https://github.com/ceritium/steam_queue/commit/bf340e2), each row of `steam_queue_keys` remembered where to begin:

- `slots_from`, an id that no job with a slot is below.
- `blocked_from_priority` and `blocked_from_id`, the position of the first blocked job, as they're sorted by priority and id.

Both moved forward 1 of every 64 times that a job ended, when its key was counted, and back if a job went in before them. Being behind is harmless, as it only reads more rows. Being ahead isn't: nobody sees the jobs before it.

Giving more priority to a blocked job puts it before `blocked_from`. So a trigger moved it back, and locked the key until the app's transaction ended. That's where most of the problems with the keys came from:

- Two bugs that left jobs blocked forever.
- A deadlock between a worker and an app that changed several jobs in a transaction.

## Decision

Remove both, with the trigger. The next job is looked for from the beginning of the key.

## Consequences

- Changing the priority of a job is an `UPDATE` like any other. The app never locks a key.
- The jobs with a key get slower while a long transaction is open, if a few keys have most of the jobs. With 100 keys and a million jobs waiting, in the last 30 seconds of 3 minutes:

  | Jobs per second | Before | Now |
  |---|---:|---:|
  | With the transaction | 4,357 | 1,156 |
  | Without it, after 1 minute | 6,063 | 6,061 |

- Without a long transaction it isn't slower: from 5,056 to 5,646 jobs per second with a limit of 1 on each of 100 keys, with much variation between runs.

## Alternatives

- **Remembering only `slots_from`.** It doesn't depend on the priority and gave no problems, but on its own it only helps to count, 1 of every 64 times.
- **Limiting how long a transaction can be open**, with `transaction_timeout` or `idle_in_transaction_session_timeout`. It's up to the app, and good for the rest of its tables too.

If it's ever needed again, [974481c](https://github.com/ceritium/steam_queue/commit/974481c) added it, and [9bc58f7](https://github.com/ceritium/steam_queue/commit/9bc58f7) the trigger.
