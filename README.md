# SteamQueue

An Active Job backend for PostgreSQL that lives in your application's database. Experimental.

- **Transactional.** Enqueueing is a single `INSERT` on your connection: the job commits or rolls back with your data, and takes no lock that other transactions or workers could wait for.
- **Concurrency limits** by key, with dynamic limits. A blocked job isn't picked up until it has a slot.
- **Threads or fibers.**
- **Recurring jobs that aren't lost** if no worker was running when they were due.
- **No extra processes.** A single process is enough. Any worker schedules, unblocks, and recovers the jobs of dead workers.

## Installation

```ruby
gem "steam_queue"
gem "async" # only for fibers
```

```sh
bin/rails generate steam_queue:install
bin/rails db:migrate
bundle exec steam_queue --threads 5
```

The generator sets `config.active_job.queue_adapter = :steam_queue` in production.

Each worker needs `threads + 1` database connections. Fibers (`--fibers 100`) need `config.active_support.isolation_level = :fiber`, and share the connection pool between them.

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

With more than one process, a supervisor forks them, replaces the ones that die and returns their jobs to the queue right away. Workers accept `queues`, `threads` or `fibers`, `processes`, `polling_interval`, `shutdown_timeout`, `heartbeat_interval`, `alive_threshold` and `max_crashes`.

### Stopping

`TERM` and `INT` wait for running jobs up to `--shutdown-timeout` (25 s) and then return them to the queue. See `steam_queue --help`.

## Transactions

Active Job enqueues inside the current transaction unless a job sets `enqueue_after_transaction_commit = true`. Leave it unset to have the job committed with your data. An error while enqueueing raises.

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

Raising a limit unblocks jobs right away. Lowering it doesn't interrupt the jobs that already have a slot. `set_limit` locks the key until the transaction commits, so call it outside long ones.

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

Schedules are parsed by [Fugit](https://github.com/floraison/fugit), in the application's time zone unless they have their own.

The next run is stored in the database and advances in the transaction that enqueues the job, so each run is enqueued once. Runs missed while no worker was alive are enqueued as a single job when one comes back.

## Failures

Jobs run **at least once**, so they must be idempotent.

- A job that raises, after its `retry_on`, stays in `SteamQueue::Job.failed` with its error. `job.retry!` enqueues it again.
- If a worker dies, its jobs keep their slot and run again right away if it had a supervisor, or after 60 s without a heartbeat. A job that kills 3 workers is marked as failed.
- Finished jobs are deleted.

## Ideas

- Dynamic recurring jobs, created and removed at runtime (e.g. `SteamQueue::Recurring.schedule("report/42", ...)`). The next run is already in the database; the job's class and arguments, now only in the YAML file, would be stored there too.
- Ractor workers, once Rails supports running applications in ractors.

## Development

```sh
createdb steam_queue_test
bundle exec rake test             # DATABASE_URL to use another database, which is wiped
STRESS=1000 bundle exec rake test # heavier stress test
```
