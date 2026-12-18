# Known cases

Looked at and left as they are. They aren't bugs to report or fix, unless something here turns out to be wrong.

## Recurring jobs

- **A schedule can run at other times than its phrase says.** Any that [Fugit](https://github.com/floraison/fugit) turns into one cron is accepted, as in Solid Queue and GoodJob. `every 90 minutes` and `every 2 hours from 8am to 6pm` run every hour, and `every 10 days` also runs on the 31st and the 1st. It's up to whoever writes the schedule, who can always write the cron. Guessing from the phrase also rejected correct ones. Only random times (`~`) and phrases that need several crons raise.
- **`every 5 minutes at 8am` raises a `NoMethodError`** that doesn't name the task. It comes from Fugit, and the worker doesn't start, as with any other invalid schedule.

## Fiber workers

- **A job can still stop the reactor, and its worker with it**, with an error that isn't a `StandardError` in an `Async` or `Sync` block inside a plain fiber, such as an `Enumerator` read with `next`. No job is lost nor repeated: those running are interrupted. Preventing it means patching `Async::Task` for the whole process.
- **When the reactor stops, some of its jobs fail with `Async::Cancel`** instead of `SteamQueue::Interrupted`, so a `retry_on` for the latter doesn't retry them. They stay in `SteamQueue::Job.failed`.

## Active Job

- **A job run with `perform_now` inside another one that fails and has a `retry_on` is enqueued**, and the outer job goes on as if it had finished. That's how Active Job works with any adapter.
