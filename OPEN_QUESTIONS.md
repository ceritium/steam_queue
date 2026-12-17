# Open questions

Decisions made without discussing them, and doubts to settle before a first release.

## Batches

1. **`on_failure` fires at the first failure**, like GoodJob's `on_discard`, and not when the batch ends, like Solid Queue's. For the latter there is `on_finish` plus `batch.failed?`. Is the name clear enough?
2. **Retrying a failed job reopens its batch**, so its callbacks can be enqueued more than once. Solid Queue leaves the batch as failed; GoodJob reopens it only with `batch.retry`.
3. **Finished batches are kept for a day**, or for longer if they have failed jobs or callbacks that haven't finished. Is a day right, and should failed ones be kept forever?
4. **Nested batches are independent.** Should a batch be able to wait for another one?
5. **No way to cancel a batch.** Neither Solid Queue nor GoodJob has it, but it's the natural thing to do from `on_failure`.
6. **Adding jobs locks the batch until the commit**, because of `total_jobs`. Many parallel jobs adding to the same batch inside long transactions would wait for each other.
7. **Jobs of another adapter inside the block are ignored** without any warning.

## Continuations

8. **The progress is saved every 5 s** outside transactions. Should it be configurable, or per job?
9. **`resume_options` waits 5 s by default** in Rails, also when a deploy interrupts the job. The job also gives up its concurrency slot meanwhile. Should an interrupted job go back to the queue at once, keeping its slot?
10. **Advancing the cursor inside a transaction** is only safe with this backend. Is it a feature to promote, or a trap for whoever switches to another one?
11. **Private API of Rails.** Saving the progress overrides `checkpoint!` and `resume_job`, both undocumented. Better to propose a public hook to Rails?
12. **A job that another worker took over** stops with an exception that also runs its `after_discard` blocks, although the job isn't discarded.

## Transactions

13. **Rails 8.2 defaults to `enqueue_after_transaction_commit = true`**, which breaks the guarantee this gem is about. The generator sets it to `false` for the whole app, and workers warn if it isn't. Should the adapter ignore it?
14. **Only `ActiveRecord::Base`'s database is supported.** Should the queue be able to live in another one, losing the transactions?

## Design

15. **Slots are handed over without counting them**, except 1 of every 64 times or if the limit changed. A slot leaked by deleting a running job with SQL is recovered then, or at the next heartbeat if the key was left without any. Is that enough, or should that be forbidden with a trigger?
16. **Upgrades**: each change of the tables or the functions is a migration. Old workers run with the new functions during a deploy, which only works if each change is compatible with the previous version. Nothing checks that yet.
17. **Executions are kept for a day**, like Solid Queue's finished jobs; GoodJob keeps them for 14. They include the arguments, unless the job has `log_arguments = false` or with `SteamQueue.record_arguments = false`. Should they be left out by default? There's no dashboard.
18. **Queues: order, weights and wildcards.** Measured with a prototype and a million ready jobs (ms per claim of 5, median):

    | Queues | `*` | List by priority (today) | List in order | Find the names for a wildcard |
    |---:|---:|---:|---:|---:|
    | 3 | 0.11 | 0.14 | 0.12 | 0.07 |
    | 10 | 0.11 | 0.19 | 0.14 | 0.10 |
    | 100 | 0.12 | 1.24 | 0.57 | 0.58 |
    | 1000 | 0.11 | 10.74 | 2.80 | 5.86 |

    - Order costs nothing, but needs a cursor for each queue instead of one for all.
    - Weights can be the same query with the list shuffled by weight before each claim, as Sidekiq does.
    - Finding the names takes 33 ms with 200,000 finished jobs that can't be cleaned up because of a long transaction. They should be remembered and looked for from time to time, not in each claim.
    - Should a list mean order, as in Solid Queue, or priority, as today and in GoodJob?
19. **PgBouncer** in transaction mode should work, without `LISTEN`/`NOTIFY`, but hasn't been tested.
20. **Partitioned tables.** Not for the queue: partitioning by state would move the row to another partition in each change, which costs more than a partial index. For the history, partitions by day would delete old jobs by dropping a table. Not needed yet, as someone has to create the partitions: a worker deletes about 300,000 old jobs per second on a laptop.
21. **Interrupted jobs fail unless they handle the error**, also when a deploy cuts them off. Solid Queue, GoodJob and Sidekiq run them again in that case. An interrupted job keeps its slot until a worker of its queue has a free thread to raise the error.
22. **Keys are limited to 512 characters and queues to 255.** Longer ones raise when enqueueing. Should long keys be hashed instead?
23. **`default_transaction_isolation` must be `read committed`**, PostgreSQL's default. With `repeatable read` a slot may not be handed over until the next heartbeat. Workers warn about it. Should they refuse to start?
