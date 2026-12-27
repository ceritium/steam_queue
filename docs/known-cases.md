# Known cases

Looked at and left as they are. They aren't bugs to report or fix, unless something here turns out to be wrong.

## Recurring jobs

- **A schedule can run at other times than its phrase says.** Any that [Fugit](https://github.com/floraison/fugit) turns into one cron is accepted, as in Solid Queue and GoodJob. `every 90 minutes` and `every 2 hours from 8am to 6pm` run every hour, and `every 10 days` also runs on the 31st and the 1st. It's up to whoever writes the schedule, who can always write the cron. Guessing from the phrase also rejected correct ones. Only random times (`~`) and phrases that need several crons raise.
- **`every 5 minutes at 8am` raises a `NoMethodError`** that doesn't name the task. It comes from Fugit, and the worker doesn't start, as with any other invalid schedule.
- **Fugit also decides what happens when the clock changes.** A daily task can run twice on the night that repeats its hour. In zones that change at midnight, like those of Chile, Cuba or Lebanon, a weekly run can be skipped, and a monthly one at midnight can wait, with an error, until the change. Our own calculation avoided it, but took more code than it was worth.
- **If the database's clock was ahead and is corrected, the tasks that ran meanwhile wait** until it gets to that time again, as their next run is stored. At most they're late by as much as it was ahead. Storing it is what keeps the runs missed while no worker was alive.
- **A removed task can run once outside its schedule when it's back**, if a worker with the previous file enqueued it during the deploy that removed it, and no other worker has started since. If in doubt, a run too many is better than one too few.
- **A run can be skipped if a worker with the previous file restarts during the deploy that adds its task**, and then no worker is alive at its time. It's the same as a task that was removed and is back, so it's reported as that.

## Concurrency limits

- **A stuck key can wait for the [sweep](adr/0001-sweeping-keys.md), about 10 minutes, if more than 1,000 keys are over their limit at once**, after lowering it. They're marked too, and each heartbeat fills at most 1,000 of the marked keys, usually the same ones. It also takes the app changing the next job of the key just as the one before ends. Choosing them at random would avoid it, but isn't worth a migration.
- **A job that hangs holds its key until its worker stops or dies**, and the next jobs of the key wait meanwhile, as in GoodJob. There's no maximum running time: cutting a job off with `Thread#raise` or `Timeout` can leave connections and locks half done, and letting the next one in, as Solid Queue's `duration:` does, breaks the limit. Give the job its own timeouts, e.g. for HTTP and `statement_timeout`, and [`SteamQueue::Overrun`](../README.md#jobs-that-run-for-too-long) to know about it.

## Fiber workers

- **A job can stop the reactor, and its worker with it**, if a task that it starts with `Async` or `Fiber.schedule` raises something that isn't a `StandardError`, like `NotImplementedError`. No job is lost nor repeated: those running are interrupted, and those that hadn't started go back to the queue.
- **When the reactor stops, some of its jobs fail with `Async::Cancel`** instead of `SteamQueue::Interrupted`, so a `retry_on` for the latter doesn't retry them. They stay in `SteamQueue::Job.failed`.

## Workers that stop or die

- **A job cut off by a shutdown can get `WorkerDied` instead of `WorkerStopped`**, if the platform kills the worker before its `shutdown_timeout`, or if the job takes more than 5 seconds to die, e.g. in an `ensure`. Nobody is left to release it, so another worker does when it misses the heartbeats, 60 seconds by default, and the job keeps its slot meanwhile. It isn't lost nor repeated. Solid Queue doesn't tell the first case from a crash either. Storing that the worker was stopping would take a column, and the job would be cut off anyway: give it more time, or handle `SteamQueue::Interrupted`.
- **A job can end well and stay failed with `WorkerDied`**, if its worker comes back after it was given up for dead, e.g. because the computer slept for more than 60 seconds. That error always means that nobody knows whether the job ended. Accepting the late result took a column, and only helped if the job hadn't been retried yet.
- **An interrupted job whose arguments can't be loaded gets `ActiveJob::DeserializationError`**, not `WorkerDied`. A `retry_on` for it can repeat the job, if they load the next time.

## Mistakes of a job that affect others

- **Killing its thread and avoiding that it dies**, e.g. with a `return` in an `ensure`. Active Record rolls back the transactions of the next jobs of that thread. With a plain `Thread.exit` only that job fails.
- **Calling `fork` without a block**, as the child goes on as if it was the worker. Use a block, or `exit!`.
- **Calling `clear_all_connections!`**, which closes the ones of the whole process. Rails waits up to 10 seconds for the rest to be free, and the worker runs nothing meanwhile. Then it closes them anyway: if another job had a transaction open, what it did is lost, and what it does next is committed query by query. It's the same in any process with threads.
- **Calling `connecting_to`**, which Rails advises against: the next jobs of the thread use the same role. `connected_to` with a block is fine.
- **Opening a transaction with SQL (`BEGIN`) and rescuing a `Timeout` that cuts off one of its queries.** It's rolled back, and the job counts as succeeded. Use `transaction`.
- **Using a `Timeout` that fires just as the `BEGIN` of a transaction is answered**, before Active Record takes note. The job fails with `LeftOpen`, even if it has a `retry_on` for the timeout or rescues it. We only saw it by forcing that moment. A slow `BEGIN` is fine.
- **Leaving another `search_path`, if the tables of the queue are in that schema too**, e.g. with Apartment and `switch!`. The job is finished in the wrong tables, so it's run again every 10 seconds. `switch` with a block is fine.
- **An `on_overrun` that hangs**, as the other jobs noticed in the same heartbeat may never be told. Those of the next heartbeats are, and no job is affected. A thread for each would tell them all, but 50 jobs at once would start 50 threads, and a queue of notices isn't worth it for something so rare. Give the block its own timeouts.

## Failover

- **A job can run again after a failover to an asynchronous replica** that didn't have its end yet. For the worker, it's a job that it claimed and never started. It doesn't happen with synchronous replicas.

## Active Record

- **Two bugs of Rails can lose an open transaction** if its connection drops: if it drops again while it reconnects, the rest is committed query by query; and if the error is rescued inside the transaction, it seems committed. They affect any app, with or without this gem. Rails has fixed them, but hasn't released it.

## Active Job

- **The worker doesn't warn if Active Job enqueues in another adapter**, e.g. because `config.active_job.queue_adapter` is missing in production, as neither Solid Queue nor GoodJob does: an app can use several, and choose one for each job.
- **The worker only warns if `ActiveJob::Base` enqueues after the commit**, not if a job or `ApplicationJob` does, as setting it there is a choice (see Transactions in the README). Neither Solid Queue nor GoodJob warns.
- **A job run with `perform_now` inside another one that fails and has a `retry_on` is enqueued**, and the outer job goes on as if it had finished. That's how Active Job works with any adapter.
- **A retry goes back to the queue and priority that the job was enqueued with**, even if they were changed later in its row, as in Solid Queue and GoodJob: Active Job keeps both in the job's data. If no worker serves that queue, the job waits there and keeps the slot of its concurrency key. So after moving the jobs of a queue, keep a worker on it until they're done. `retry!` does keep the changes.

## Upgrading

- **`steam_queue:update` copies again the migrations that it doesn't find in `db/migrate`**, e.g. if the app squashed them or keeps them in another folder, as GoodJob's does. Delete the copies before migrating. If the first one is among them, `db:migrate` fails on it, as its tables exist, and nothing changes.
