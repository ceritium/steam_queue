# SteamQueue

[![Test](https://github.com/ceritium/steam_queue/actions/workflows/test.yml/badge.svg?branch=master)](https://github.com/ceritium/steam_queue/actions/workflows/test.yml)

An Active Job backend for PostgreSQL that lives in your application's database.

> [!WARNING]
> **This is an experiment. Don't use it in production.** It has never run a real application. Reviews still find serious bugs, including jobs that are lost, repeated or stuck. Its API and its tables can change at any time, without a way to upgrade. For production use [Solid Queue](https://github.com/rails/solid_queue) or [GoodJob](https://github.com/bensheldon/good_job).

- **Transactional.** Enqueueing is a single `INSERT` on your connection: the job commits or rolls back with your data, and takes no lock that other transactions or workers could wait for.
- **Concurrency limits** by key, with dynamic limits. A blocked job isn't picked up until it has a slot.
- **Threads or fibers.**
- **Batches** that enqueue other jobs when they finish.
- **Continuations that keep their progress** even if their worker is killed.
- **Recurring jobs that aren't lost** if no worker was running when they were due.
- **No extra processes.** A single process is enough. Any worker schedules, unblocks, and recovers the jobs of dead workers.

## Installation

It needs Ruby 3.4, Rails 8.1 and PostgreSQL 15, or later versions.

It isn't in RubyGems yet:

```ruby
gem "steam_queue", github: "ceritium/steam_queue"
gem "async" # only for fibers
```

```sh
bin/rails generate steam_queue:install
bin/rails db:migrate
bundle exec steam_queue --threads 5
```

The generator sets `config.active_job.queue_adapter = :steam_queue` in production, and `enqueue_after_transaction_commit = false` (see [Transactions](#transactions)). Set the adapter in development too if you use batches or continuations, which need it. `table_name_prefix` and `table_name_suffix` aren't supported.

Each worker needs `threads + 1` database connections, and Rails gives 5 by default: set `max_connections` in `config/database.yml`. Fibers (`--fibers 100`) need `config.active_support.isolation_level = :fiber`, and share the connection pool between them.

### Coming from Solid Queue

New Rails apps come with it. Once its jobs have finished, remove:

- The gem, `config.solid_queue` and `bin/jobs`.
- `plugin :solid_queue` in `config/puma.rb` and `SOLID_QUEUE_IN_PUMA` in `config/deploy.yml`. Otherwise it also enqueues the tasks in `config/recurring.yml`, and they run twice.
- `config/queue.yml` and `config/recurring.yml`, or adapt them: SteamQueue reads them too, but their options are others.

Jobs with `limits_concurrency` need `include SteamQueue::Concurrency`.

### Several workers

`steam_queue` with any worker option (`--queues`, `--threads`, `--fibers`...) runs one worker in one process, without a supervisor. Run as many as you need, e.g. from a Procfile or in containers.

To start them all with one command, describe them in `config/queue.yml` and run `steam_queue` without options:

```yaml
production:
  shutdown_timeout: 20 # for all the workers
  workers:
    - queues: [ default, mailers ]
      threads: 5
      processes: 2
    - queues: llm
      fibers: 100
```

With more than one process, a supervisor forks them and replaces the ones that die. Workers accept `queues`, `threads` or `fibers`, `processes`, `polling_interval`, `shutdown_timeout`, `heartbeat_interval` and `alive_threshold`.

### Latency

Idle workers look for jobs every 0.1 s (`polling_interval`). To run them as soon as they're committed, enable `LISTEN`/`NOTIFY` in an initializer:

```ruby
SteamQueue.listen_notify = true
```

Each worker then keeps one more connection, outside the pool. Polling remains as a fallback, for scheduled jobs, and for those that get their slot from another worker, so you can raise `polling_interval` if those can wait. Behind PgBouncer in transaction mode notifications don't arrive, and workers just poll.

The notification is sent after the commit, as an extra query, because `NOTIFY` inside a transaction serializes commits across the server.

### Queues

```yaml
workers:
  - queues: [ critical, mailers_*, "*" ]  # in this order
  - queues: [ "*", -llm, -*_slow ]        # all but these
```

- A worker takes jobs from a queue only if the ones before it in the list have none ready. If those are never empty the last ones never run, so give them another worker.
- `*` stands for any text, anywhere in the name. On its own it's every queue. Quote the names that start with it, which YAML would reject.
- The queues that start with `-` are left out, wherever they are in the list.
- The queues that match the same entry are mixed by the `priority` of their jobs, which is also the order inside each queue.

New queues are found as soon as they have jobs. Patterns and exclusions look for the names of the queues often, which takes about 0.6 ms with 100 queues. Plain names and `"*"` don't need it.

### Stopping

`TERM` and `INT` wait for running jobs for 25 s, and then [interrupt](#interrupted-jobs) the ones that haven't ended. Change it with `shutdown_timeout` in `config/queue.yml`, for all the workers or for one of them, or with `--shutdown-timeout`:

```yaml
production:
  shutdown_timeout: 60
  workers:
    - queues: default
    - queues: imports
      shutdown_timeout: 600
```

Whatever runs the workers must wait longer before it kills them: 10 s more than the longest one with a supervisor (e.g. `terminationGracePeriodSeconds` in Kubernetes, 30 s by default, or `kill_timeout` in Fly.io, 5 s).

## Transactions

The queue is in the database of `ActiveRecord::Base`, in its default shard. From another database, shard or replica jobs are enqueued there too, but not in the transactions of the others.

With `config.active_job.enqueue_after_transaction_commit = false`, jobs are enqueued inside the current transaction and committed with your data. An error while enqueueing raises. The retry of a job is different: it's enqueued when the job ends, once, even if `retry_job` was called in a transaction that was rolled back. If it waits for the commit of that transaction, as below, the job fails.

Rails 8.2 changes the default to `true`, which enqueues after the commit: if the process dies in between, the job is lost. It only makes sense for jobs that depend on a transaction in another database.

## Concurrency limits

```ruby
class SyncJob < ApplicationJob
  include SteamQueue::Concurrency

  limits_concurrency key: ->(account) { account.id }, to: ->(account) { account.plan.max_jobs }
end
```

`key` and `to` are evaluated when enqueueing, with the job's arguments. Keys are scoped to the class: `SyncJob/42`. A `nil` key doesn't limit the job. The most recently enqueued job sets the limit of its key.

```ruby
SteamQueue.set_limit("SyncJob/42", 5)   # overrides the jobs' limit
SteamQueue.set_limit("SyncJob/42", 0)   # pauses the key
SteamQueue.set_limit("SyncJob/42", nil) # back to the jobs' limit
```

Raising a limit unblocks jobs right away. Lowering it doesn't interrupt the jobs that already have a slot. `set_limit` locks the key until the transaction commits, so call it outside long ones. So does giving more priority to a blocked job.

To remove jobs use `destroy`, which leaves those that have a slot alone. If `delete_all` or SQL deletes one of them, those waiting for its slot can wait for about 10 minutes.

## Batches

```ruby
SteamQueue::Batch.enqueue(on_success: PublishImportJob.new(import), on_failure: AlertJob, metadata: { user: }) do
  rows.each { |row| ImportRowJob.perform_later(row) }
end
```

The batch and its jobs are committed together. For many jobs, `ActiveJob.perform_all_later` inside the block enqueues them with a single `INSERT`.

- `on_failure` is enqueued the first time a job fails for good, without waiting for the rest.
- `on_success` is enqueued when all the jobs finish and none failed. Discarded jobs don't count as failed.
- `on_finish` is enqueued when all the jobs finish or fail.

A callback that can't be enqueued, e.g. because its class was removed, is kept as a failed job.

Callbacks are job classes, or instances to give them arguments and options. Both they and the jobs of the batch find it in `SteamQueue::Batch.current`, with its `metadata`, `total_jobs`, `pending_jobs`, `completed_jobs`, `failed_jobs`, `finished?`, `succeeded?` and `failed?`.

Jobs enqueued by a job of the batch don't join it unless it adds them, which is also the way to fill a big batch little by little:

```ruby
class ImportJob < ApplicationJob
  def perform(import)
    import.rows.in_batches do |rows|
      SteamQueue::Batch.current.add { ActiveJob.perform_all_later(rows.map { ImportRowJob.new(it) }) }
    end
  end
end

SteamQueue::Batch.enqueue(on_success: PublishImportJob.new(import)) { ImportJob.perform_later(import) }
```

Adding jobs to a batch that has finished raises `SteamQueue::Batch::AlreadyFinished`.

`batch.retry!` enqueues its failed jobs again, as does `retry!` on one of them. The batch is then unfinished, and enqueues its callbacks again when it finishes.

Finished batches are deleted after a day (`SteamQueue.keep_batches_for`), unless they have failed jobs.

## Continuations

[`ActiveJob::Continuable`](https://api.rubyonrails.org/classes/ActiveJob/Continuation.html) jobs are interrupted at their next checkpoint when the worker stops, and resumed by another one. Their progress is also saved at every checkpoint, and each time a step ends or its cursor advances. If the worker dies, or stops without waiting for the next checkpoint, they fail like [any other job](#interrupted-jobs), and go on from there when they're retried.

Advance the cursor after the changes of each item:

```ruby
step :rows do |step|
  import.rows.find_each(start: step.cursor) do |row|
    row.process!
    step.advance! from: row.id
  end
end
```

Only the item that was cut off halfway can be repeated, so use continuations for jobs whose steps and items can be. A step can't run, nor its cursor advance, inside a transaction: the progress could be saved without the changes, or the other way around, so it raises `ActiveJob::Continuation::CheckpointError`.

Inside `Async`, the progress is saved from any task, but only the fiber of the job can be interrupted: call `step.checkpoint!` there from time to time.

## Recurring jobs

```yaml
# config/recurring.yml
production:
  nightly_report:
    class: NightlyReportJob
    args: [ 42, { format: pdf } ]
    queue: reports
    schedule: every day at 3am
```

Schedules are parsed by [Fugit](https://github.com/floraison/fugit), in the application's time zone unless they have their own. A time that the clock skips when it changes to summer time isn't run that day, and one that it repeats when it changes back is run once, unless the task runs every hour. Intervals must fit evenly in a minute, an hour, a day or a year: `every 45 minutes` or `every 10 days` raise, as a cron would start over at the next hour or month.

The next run is stored in the database and advances in the transaction that enqueues the job, so each run is enqueued once. Runs missed while no worker was alive are enqueued as a single job when one comes back. If workers have different schedules for a task, the last one to start decides.

## Failures

A job is never lost, and it isn't repeated unless you ask for it. If something goes wrong halfway it fails, and stays in `SteamQueue::Job.failed` with its error until you retry it or delete it.

- A job that raises fails, unless its `retry_on` or `discard_on` handle the error. `job.retry!` enqueues it again. If a `before_enqueue` aborts the retry, it fails too.
- If a worker dies, or stops before a job ends, the job may have run in part, so it isn't run again. Another worker raises `SteamQueue::WorkerDied` or `SteamQueue::WorkerStopped` in its place, and it fails unless it [handles the error](#interrupted-jobs).
- A job that leaves a transaction open fails, as its changes are rolled back.
- Every execution is [recorded](#history), with its error.

Failures go to [`Rails.error`](https://guides.rubyonrails.org/error_reporting.html). To send them somewhere else, set a callback. It receives the error and the `SteamQueue::Job`, once the job has failed for good, whatever the reason:

```ruby
# config/initializers/steam_queue.rb
SteamQueue.on_failure = ->(error, job) do
  Sentry.capture_exception(error, extra: { job_id: job.id, job_class: job.job_class })
end
```

It's called once, right after the job fails, so it isn't if the worker is killed at that moment. Error trackers with an Active Job integration already report the errors that jobs raise; check that you don't get them twice.

### Interrupted jobs

Jobs that can run again, e.g. because they're idempotent, say so with Active Job's own `retry_on`. `discard_on` and `rescue_from` work too:

```ruby
class ImportJob < ApplicationJob
  retry_on SteamQueue::WorkerStopped            # a deploy cut it off
  retry_on SteamQueue::WorkerDied, attempts: 3  # its worker was killed, perhaps by the job itself
end
```

`SteamQueue::Interrupted` is for both. They aren't `StandardError`s, so a generic `retry_on StandardError` doesn't repeat these jobs.

- How long a worker waits for its jobs before it stops is the [`shutdown_timeout`](#stopping).
- A dead worker is noticed right away if it has a supervisor, and otherwise after 60 s without a heartbeat (`alive_threshold`).
- The job keeps its concurrency slot until a worker of its queue handles the error.
- [Continuations](#continuations) need a `retry_on` too, but they don't start over.

## History

Each execution of a job is recorded in `SteamQueue::ExecutionRecord` when it ends, in the same transaction:

```ruby
SteamQueue::ExecutionRecord.where(active_job_id: job.job_id).order(:id).pluck(:outcome, :started_at, :finished_at, :error)
```

| Outcome | |
|---|---|
| `succeeded` | |
| `retried` | Raised an error handled by `retry_on`, or called `retry_job` |
| `discarded` | By `discard_on`, or by the block of `retry_on` |
| `failed` | It's now in `SteamQueue::Job.failed` |
| `crashed` | Its worker died. `finished_at` is when that was noticed |
| `interrupted` | Its worker stopped before it ended |

Failing because of an [interruption](#interrupted-jobs) isn't recorded as another execution.

It also has the arguments, queue, priority, key, batch and process. Jobs waiting or running aren't there, but in `SteamQueue::Job`.

Workers delete the records after a day. To change it, or to record nothing:

```ruby
SteamQueue.keep_executions_for = 7.days # or nil
```

Leave out the arguments of a job if they are sensitive or too large. Rails leaves them out of the logs too:

```ruby
class ChargeJob < ApplicationJob
  self.log_arguments = false
end

SteamQueue.record_arguments = false # in all the jobs
```

It applies to the jobs enqueued from then on. Their arguments are still in `steam_queue_jobs` until they finish, also while they are failed, and errors may mention them.

## Long transactions

PostgreSQL can't clean up finished jobs while a transaction that started before is open, such as a report or a `pg_dump`. The queue remembers where to start reading to skip most of them, so it slows down little: with a million jobs waiting and 100 busy keys, about 20 % after 3 minutes.

## Ideas

- Dynamic recurring jobs, created and removed at runtime (e.g. `SteamQueue::Recurring.schedule("report/42", ...)`). The next run is already in the database; the job's class and arguments, now only in the YAML file, would be stored there too.
- Ractor workers, once Rails supports running applications in ractors.

## Upgrading

```sh
bundle update steam_queue
bin/rails generate steam_queue:update   # copies the new migrations, if there are any
bin/rails db:migrate
```

Migrate before you deploy the workers: the new ones don't start until the tables are up to date, and the old ones go on working meanwhile.

## Schemas per tenant

Create the tables only in the schema that all the tenants share, e.g. `public`, and keep it in their `search_path`. A job that changes the `search_path` must restore it, as any other job can get its connection later.

## Development

To change the tables or `functions.sql`, add a migration to `lib/generators/steam_queue/migrations` that also sets the new version in the comment of `steam_queue_jobs` and runs `SteamQueue::Functions.install`. The workers of the previous version must work with the new functions: add arguments with a default value, and columns at the end.

```sh
createdb steam_queue_test
bundle exec rake test             # DATABASE_URL to use another database, which is wiped
TIMES=5 bundle exec rake stress   # heavier stress test, showing its progress
```

`benchmark/run.rb` compares it with Solid Queue and GoodJob, and `benchmark/backlog.rb` measures a queue with millions of jobs waiting.

## License

[MIT](LICENSE.txt)
