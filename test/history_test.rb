require "test_helper"

class HistoryTest < SteamQueue::TestCase
  FinishedJob = SteamQueue::FinishedJob

  class FlakyJob < ApplicationJob
    retry_on(RuntimeError, wait: 0, attempts: 3)
    def perform = executions < 2 && raise("boom")
  end

  class BrokenJob < ApplicationJob
    def perform = raise("boom")
  end

  setup { SteamQueue.keep_finished_jobs_for = 1.day }
  teardown { SteamQueue.keep_finished_jobs_for = nil }

  test "keeps finished jobs" do
    LimitedJob.set(queue: "reports", priority: 3).perform_later("a")
    LimitedJob.perform_later("a")
    batch = SteamQueue::Batch.enqueue { RecordJob.perform_later("b") }
    drain

    assert_equal [ 3, 0 ], [ FinishedJob.count, Job.count ]
    job = FinishedJob.find(1)
    assert_equal [ "LimitedJob", "reports", 3, "LimitedJob/a", [ "a" ], 1 ],
      [ job.job_class, job.queue, job.priority, job.key, job.payload["arguments"], job.attempt ]
    assert job.created_at <= job.started_at
    assert_operator job.duration, :>, 0
    assert_equal batch.id, FinishedJob.find(3).batch_id
    assert batch.reload.succeeded?
  end

  test "keeps each attempt, and not failed jobs" do
    job = FlakyJob.perform_later
    BrokenJob.perform_later
    drain
    assert_equal [ [ job.job_id, 1 ], [ job.job_id, 2 ] ], FinishedJob.order(:id).map { |finished| [ finished.active_job_id, finished.attempt ] }
    assert_equal "failed", Job.sole.state
  end

  test "doesn't keep them by default" do
    SteamQueue.keep_finished_jobs_for = nil
    RecordJob.perform_later("a")
    drain
    assert_equal 0, FinishedJob.count
  end

  test "workers delete the old ones" do
    5.times { RecordJob.perform_later("a") }
    drain
    FinishedJob.where(id: 1..4).update_all(finished_at: 2.days.ago)
    FinishedJob.clear(1.day.ago, batch_size: 2)
    assert_equal [ 5 ], FinishedJob.ids

    FinishedJob.update_all(finished_at: 2.days.ago)
    with_worker(heartbeat_interval: 0.1) { wait_until { FinishedJob.none? } }
  end
end
