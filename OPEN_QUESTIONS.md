# Open questions

Decisions made without discussing them, and doubts to settle before a first release. What was looked at and left as it is, is in [known cases](docs/known-cases.md).

## Left out

1. **Batches and continuations** were removed until the rest is solid. [a384531](https://github.com/ceritium/steam_queue/commit/a384531) has the last version. What they taught: keep the progress in a column of its own, as each checkpoint also rewrote the arguments, with what the job had changed in them; don't copy it anywhere else; and don't interrupt a continuation run with `perform_now` inside another job, which would go on as if it had finished.

## Transactions

2. **Rails 8.2 defaults to `enqueue_after_transaction_commit = true`**, which breaks the guarantee this gem is about. The generator sets it to `false` for the whole app, and workers warn if it isn't. Should the adapter ignore it?
3. **Only `ActiveRecord::Base`'s database is supported.** Should the queue be able to live in another one, losing the transactions?

## Design

4. **Slots are handed over without counting them**, except 1 of every 64 times or if the limit changed. A slot leaked by deleting a running job with SQL is recovered then, or in the next [sweep of the keys](docs/adr/0001-sweeping-keys.md) if the key was left without any. Is that enough?
5. **Upgrades**: each change of the tables or the functions is a migration. Old workers run with the new functions during a deploy, which only works if each change is compatible with the previous version. Nothing checks that yet.
6. **Executions are kept for a day**, like Solid Queue's finished jobs; GoodJob keeps them for 14. They include the arguments, unless the job has `log_arguments = false` or with `SteamQueue.record_arguments = false`. Should they be left out by default? There's no dashboard.
7. **The order of the queues is strict**, so the last ones can starve. Sidekiq also has weights, which here would be shuffling the list before each claim. Not needed yet.
8. **PgBouncer** in transaction mode should work, without `LISTEN`/`NOTIFY`, but hasn't been tested.
9. **Partitioned tables.** Not for the queue: partitioning by state would move the row to another partition in each change, which costs more than a partial index. For the history, partitions by day would delete old jobs by dropping a table. Not needed yet, as someone has to create the partitions: a worker deletes about 300,000 old jobs per second on a laptop.
10. **Interrupted jobs fail unless they handle the error**, also when a deploy cuts them off. Solid Queue, GoodJob and Sidekiq run them again in that case. An interrupted job keeps its slot until a worker of its queue has a free thread to raise the error.
11. **Keys are limited to 512 characters and queues to 255.** Longer ones raise when enqueueing. Should keys be looked up by a 64-bit hash, like in Solid Cache? Longer ones would fit and the indexes would be smaller, but nobody has measured by how much, and two keys with the same hash would share their limit.
12. **`default_transaction_isolation` must be `read committed`**, PostgreSQL's default. With `repeatable read` a slot may not be handed over until the next heartbeat. Workers warn about it. Should they refuse to start?
13. **A host that vanishes** halfway through a transaction that locks a key holds its jobs, though not those of other keys, until PostgreSQL notices: 2 hours by default (`tcp_keepalives_idle`). Workers also wait for the system's timeout if the database's host vanishes. Should the README recommend shorter ones?
14. **Two bugs of Rails lose the open transaction** if its connection drops. `lib/steam_queue/reconnection.rb` fixes them for the whole app. Rails has fixed them too, but hasn't released it: remove ours then.
15. **A retry goes to the queue and with the priority that the job was enqueued with**, even if they were changed later in its row. Should the row decide?
