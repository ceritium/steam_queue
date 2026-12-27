# SteamQueue

[![Test](https://github.com/ceritium/steam_queue/actions/workflows/test.yml/badge.svg?branch=master)](https://github.com/ceritium/steam_queue/actions/workflows/test.yml)

An Active Job backend for PostgreSQL that lives in your application's database.

> [!WARNING]
> **This is an experiment. Don't use it in production.** It has never run a real application. Reviews still find serious bugs, including jobs that are lost, repeated or stuck. Its API and its tables can change at any time, without a way to upgrade. For production use [Solid Queue](https://github.com/rails/solid_queue) or [GoodJob](https://github.com/bensheldon/good_job).

- **Transactional.** Enqueueing is a single `INSERT` on your connection: the job commits or rolls back with your data, and takes no lock that other transactions or workers could wait for.
- **Concurrency limits** by key, with dynamic limits. A blocked job isn't picked up until it has a slot.
- **Threads or fibers.**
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

The generator sets `config.active_job.queue_adapter = :steam_queue` in production, and `enqueue_after_transaction_commit = false` in `config/initializers/steam_queue.rb` (see [Transactions](#transactions)). `table_name_prefix` and `table_name_suffix` aren't supported.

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

Each worker then keeps one more connection, outside the pool. Polling remains as a fallback, for scheduled jobs, for those that get their slot from another worker, and for those that a worker gives back when it stops, so you can raise `polling_interval` if those can wait.

Through PgBouncer in transaction mode notifications don't arrive, and workers just poll. To listen on a direct connection, give the name of an Active Record class that has one:

```ruby
SteamQueue.listen_with = "DirectRecord"
```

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

New queues are found as soon as they have jobs.

#### The cost of patterns

A plain name and `"*"` cost the same however many queues there are. Patterns, and `"*"` with exclusions, first find the names of the queues and then look in each one that matches, so it depends on how many of them have jobs ready. With 4 workers of 5 threads, on the computer of the [benchmark](#benchmark):

| Queues that match | 2 | 10 | 100 | 1,000 |
|---|---:|---:|---:|---:|
| Empty jobs per second (13,500 with `"*"`) | 12,700 | 12,100 | 8,000 | 1,700 |
| Added to each search for jobs, at most | | 0.2 ms | 1.3 ms | 9 ms |

A worker searches when a thread is free, so it's noticed with many short jobs, and hardly with a few dozen queues or jobs that take longer: with 100 queues and jobs of 50 ms it was 8% slower. With hundreds of queues, e.g. one per customer, use `"*"` with priorities, or a single queue with a [concurrency key](#concurrency-limits).

#### What to watch

How long the oldest job ready in each queue has been waiting. If it keeps growing, there aren't enough workers for that queue, or the ones before it in their list never empty. The number of rows is also how many queues the patterns have to look in:

```sql
SELECT queue, count(*) AS jobs, now() - min(greatest(created_at, run_at)) AS oldest
FROM steam_queue_jobs WHERE state = 1 GROUP BY queue ORDER BY oldest DESC;
```

It counts the time that a job waited for its concurrency key too, and reads all the jobs ready, so don't run it every second with millions of them.

If you use patterns, also what each search takes, with [`pg_stat_statements`](https://www.postgresql.org/docs/current/pgstatstatements.html). If it goes up there are more queues, or a [long transaction](#long-transactions) is open:

```sql
SELECT substring(query FROM 'steam_queue_[a-z]+') AS function, sum(calls) AS calls, sum(total_exec_time) / sum(calls) AS mean_ms
FROM pg_stat_statements WHERE query LIKE 'SELECT * FROM steam_queue_%' GROUP BY 1;
```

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

With `enqueue_after_transaction_commit = false` on `ActiveJob::Base`, jobs are enqueued inside the current transaction and committed with your data. An error while enqueueing raises. The retry of the job that a worker is running is different: it's enqueued when the job ends, once, even if `retry_job` was called in a transaction that was rolled back. If it waits for the commit of that transaction, as below, the job fails.

Rails 8.2 changes the default to `true`, which enqueues after the commit: if the process dies in between, the job is lost. It only makes sense for jobs that depend on a transaction in another database. Rails ignores `config.active_job.enqueue_after_transaction_commit`: set it on the class.

## Concurrency limits

```ruby
class SyncJob < ApplicationJob
  include SteamQueue::Concurrency

  limits_concurrency key: ->(account) { account.id }, to: ->(account) { account.plan.max_jobs }
end
```

`key` and `to` are evaluated when enqueueing, with the job's arguments. Keys are scoped to the class: `SyncJob/42`. A `nil` key doesn't limit the job.

The most recently enqueued job sets the limit of its key. Raising it unblocks the jobs that were waiting, and lowering it doesn't interrupt those that already have a slot.

To remove jobs use `destroy`, which leaves those that have a slot alone. If `delete_all` or SQL deletes one of them, those waiting for its slot can wait for about 10 minutes.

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

Schedules are parsed by [Fugit](https://github.com/floraison/fugit), in the application's time zone unless they have their own. A time that the clock skips when it changes to summer time isn't run that day, and one that it repeats when it changes back can run twice. It turns phrases into a cron, which can't express all of them: `every 90 minutes` runs every hour. For anything unusual, write the cron yourself.

The next run is stored in the database and advances in the transaction that enqueues the job, so each run is enqueued once. Runs missed while no worker was alive are enqueued as a single job when one comes back. If workers have different schedules for a task, the last one to start decides.

A task that isn't in the file when a worker starts is marked as removed, and if it comes back it waits for its next run. So give the same file to all the workers, or they mark each other's tasks, which are then skipped if their own workers are down at that time. A worker without a file doesn't mark any.

A run enqueued more than 5 minutes late, or skipped because its task had been removed, goes to `Rails.error` as a `SteamQueue::Recurring::MissedRun`, with its `key` and `run_at`. While no worker is alive nobody can report it, so check it from somewhere else, such as a health check of the web server:

```ruby
SteamQueue::Recurring::Record.overdue.none?
```

To see the tasks, and the last 100 runs of one:

```
$ bundle exec steam_queue recurring
TASK            SCHEDULE          NEXT RUN                   LAST RUN                   STATUS
nightly_report  every day at 3am  2026-12-20 03:00:00 +0100  2026-12-19 03:00:00 +0100  failed

$ bundle exec steam_queue recurring nightly_report
RUN                        ENQUEUED                   STATUS     ERROR
2026-12-19 03:00:00 +0100  2026-12-19 03:00:00 +0100  failed     RuntimeError: the report has no data
2026-12-18 03:00:00 +0100  2026-12-18 03:00:00 +0100  succeeded
2026-12-17 03:00:00 +0100  2026-12-17 03:00:00 +0100  finished
```

The status is the one of the job, or the outcome in its [history](#history). `finished` means that its record was already deleted, after a day by default. Failed jobs are kept, so it didn't fail, unless someone deleted it. The same is in `SteamQueue::Recurring::Record` and `SteamQueue::Recurring::Run`. Only the runs enqueued in SteamQueue are recorded.

## Failures

A job is never lost, and it isn't repeated unless you ask for it. If something goes wrong halfway it fails, and stays in `SteamQueue::Job.failed` with its error until you retry it or delete it.

- A job that raises fails, unless its `retry_on` or `discard_on` handle the error. `job.retry!` enqueues it again. If a `before_enqueue` aborts the retry, or the job raises after calling `retry_job`, it fails too and isn't retried.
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

It's called right after the job fails, so it isn't if the worker is killed at that moment. Error trackers with an Active Job integration already report the errors that jobs raise; check that you don't get them twice.

### Interrupted jobs

Jobs that can run again, e.g. because they're idempotent, say so with Active Job's own `retry_on`. `discard_on` and `rescue_from` work too:

```ruby
class ImportJob < ApplicationJob
  retry_on SteamQueue::WorkerStopped            # a deploy cut it off
  retry_on SteamQueue::WorkerDied, attempts: 3  # its worker was killed, perhaps by the job itself
end
```

`SteamQueue::Interrupted` is for both. Use it if the reason doesn't matter, as a deploy also counts as `WorkerDied` if the platform kills the worker before its [`shutdown_timeout`](#stopping). They aren't `StandardError`s, so a generic `retry_on StandardError` doesn't repeat these jobs.

- How long a worker waits for its jobs before it stops is the [`shutdown_timeout`](#stopping).
- A dead worker is noticed right away if it has a supervisor, and otherwise after 60 s without a heartbeat (`alive_threshold`).
- The job keeps its concurrency slot until a worker of its queue handles the error.

### Jobs that run for too long

A job that hangs, e.g. on a request without a timeout, keeps its thread and its concurrency key until its worker stops. To know about it, say how long the jobs can take:

```ruby
class ApplicationJob < ActiveJob::Base
  include SteamQueue::Overrun

  overruns_after 10.minutes
end

class ImportJob < ApplicationJob
  overruns_after 2.hours  # or nil, for never
end
```

A job that is still running after that goes to `Rails.error` as a `SteamQueue::Overrun::StillRunning`, with the backtrace of where it is. To do something else, for all the jobs or for those of a class:

```ruby
on_overrun do |job, overrun|
  Sentry.capture_exception(overrun, extra: { job_id: job.job_id, running_for: overrun.running_for, key: overrun.key })
end
```

- The job isn't stopped, and it keeps its key: cutting it off could leave things half done, and letting the next one in would break the limit.
- Workers look in each heartbeat, every 10 s, so it can be told that much later.
- It's told once per execution. A retry starts from zero.
- The block runs in another thread, while the job goes on. It doesn't have the job's `Current`, and must not change the job.
- Give the block its own timeouts, e.g. for HTTP. If it hangs, the other jobs that were noticed in the same heartbeat may never be told.

The jobs that don't inherit from `ApplicationJob`, like those of `deliver_later` and Active Storage, need it in `ActiveJob::Base`:

```ruby
# config/initializers/steam_queue.rb
ActiveSupport.on_load(:active_job) do
  include SteamQueue::Overrun
  overruns_after 10.minutes
end
```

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

It also has the arguments, queue, priority, key and process. Jobs waiting or running aren't there, but in `SteamQueue::Job`.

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

## Dashboard

[Mission Control](https://github.com/rails/mission_control-jobs) shows the queue, without any configuration of SteamQueue. Add it, and mount it in `config/routes.rb` behind [some authentication](https://github.com/rails/mission_control-jobs#authentication):

```ruby
gem "mission_control-jobs", ">= 1.3"

mount MissionControl::Jobs::Engine, at: "/jobs"
```

It shows the jobs, their errors, the workers and the recurring tasks, and it can retry, discard and run jobs.

- Finished jobs are the ones in the [history](#history) that succeeded or were discarded. Their duration is how long they ran, without the wait. The attempts that were retried, crashed or interrupted are only in `SteamQueue::ExecutionRecord`.
- "Run now" on a blocked job runs it apart from its concurrency limit, along with those that have a slot. If it fails and is retried, it has its limit again.
- What a recurring task runs is read from `config/recurring.yml`. With another file they are shown without it, and can't be run from there.
- Queues can't be paused. Those without pending jobs are shown if they're among the last 1,000 jobs or executions.
- The arguments that aren't [recorded](#history) aren't shown either, even before the job runs.

## Long transactions

PostgreSQL can't clean up finished jobs while a transaction that started before is open, such as a report or a `pg_dump`. The jobs with a concurrency limit get slower meanwhile, if a few keys have most of them: with a million jobs waiting and 100 busy keys, from 6,000 to 1,150 jobs per second after 3 minutes. [Why](docs/adr/0002-dead-rows-of-the-keys.md).

## Ideas

- Batches, and continuations that keep their progress. Both existed until [a384531](https://github.com/ceritium/steam_queue/commit/a384531), but many of the bugs that the reviews found were in them, so they can wait until the rest is solid. Meanwhile an [`ActiveJob::Continuable`](https://api.rubyonrails.org/classes/ActiveJob/Continuation.html) job is like any other: Active Job resumes it after an error, but a worker that stops doesn't interrupt it, and its progress isn't saved until it's retried.
- Pausing a key, or changing its limit without enqueueing a job. `SteamQueue.set_limit` did both until [bf340e2](https://github.com/ceritium/steam_queue/commit/bf340e2), but as the app locked the key until its transaction ended, it could hold up other jobs and deadlock with the workers.
- Dropping an enqueue when a job with the same key is already waiting, like GoodJob's `enqueue_limit`, so that a burst of changes runs once. Meanwhile a `before_enqueue` can look for one: `SteamQueue::Job.where(key: concurrency_limit.key, state: %i[ arriving ready blocked scheduled ]).exists?`.
- Dynamic recurring jobs, created and removed at runtime (e.g. `SteamQueue::Recurring.schedule("report/42", ...)`). The next run is already in the database; the job's class and arguments, now only in the YAML file, would be stored there too.
- `steam_queue:update` copying only the migrations above the version of the tables, kept in the comment of `steam_queue_jobs`, and at `db/migrate` only when there are no tables yet.
- Ractor workers, once Rails supports running applications in ractors.

## Upgrading

```sh
bundle update steam_queue
bin/rails generate steam_queue:update   # copies the new migrations, if there are any
bin/rails db:migrate
```

Migrate before you deploy the workers: the new ones don't start until the tables are up to date, and the old ones go on working meanwhile, unless the migration says that they must be stopped.

## Schemas per tenant

Create the tables only in the schema that all the tenants share, e.g. `public`, and keep it in their `search_path`. A job that changes the `search_path` must restore it, as any other job can get its connection later.

## Benchmark

Jobs per second, and the median latency of an idle worker:

| | SteamQueue | SteamQueue, `LISTEN`/`NOTIFY` | Solid Queue | GoodJob | GoodJob, `skiplocked` |
|---|---:|---:|---:|---:|---:|
| Enqueue one by one | 7,812 | 5,902 | 2,340 | 2,670 | 2,460 |
| Enqueue one by one, with a concurrency key | 7,474 | 5,760 | 1,636 | 2,654 | 2,563 |
| Enqueue in batches of 1,000 | 28,501 | 28,856 | 11,420 | 9,435 | 8,860 |
| Run, 1 process × 5 threads | 4,752 | 4,721 | 1,121 | 572 | 714 |
| Run, 4 processes × 5 threads | 8,499 | 8,306 | 2,037 | 900 | 1,331 |
| Run 50 ms jobs, 100 fibers | 1,721 | 1,771 | 1,055 | — | — |
| Run, limit 1 on each of 100 keys, 4 × 5 | 6,052 | 6,268 | 864 | 597 | 677 |
| Run, limit 1 on a single key, 4 × 5 | 1,617 | 1,474 | 205 | 189 | 186 |
| Latency | 48 ms | 4 ms | 54 ms | 9 ms | 8 ms |

GoodJob has no fibers, and uses `LISTEN`/`NOTIFY` by default. In SteamQueue it's [optional](#latency).

Except the 50 ms ones the jobs are empty, so this is what the queue itself costs: with real jobs the difference is much smaller. Median of 3 runs on 2026-12-22, on an Apple M1 laptop that also ran PostgreSQL 17.8, with Ruby 4.0.10, Rails 8.1.4.1, Solid Queue 1.7.2 and GoodJob 4.24.2. All of them keep the history of the jobs.

`benchmark/run.rb` repeats it, and `benchmark/backlog.rb` measures a queue with millions of jobs waiting.

## Development

To change the tables or `functions.sql`, add a migration to `lib/generators/steam_queue/migrations` that also sets the new version in the comment of `steam_queue_jobs` and runs `SteamQueue::Functions.install`. The workers of the previous version must work with the new functions: add arguments with a default value, and columns at the end.

```sh
createdb steam_queue_test
bundle exec rake test             # DATABASE_URL to use another database, which is wiped
TIMES=5 bundle exec rake stress   # heavier stress test, showing its progress
```

## License

[MIT](LICENSE.txt)
