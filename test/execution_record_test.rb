require "test_helper"

class ExecutionRecordTest < SteamQueue::TestCase
  ExecutionRecord = SteamQueue::ExecutionRecord

  class Boom < StandardError; end

  class FlakyJob < ApplicationJob
    retry_on(Boom, wait: 0, attempts: 3)
    def perform = executions < 3 && raise(Boom, "attempt #{executions}")
  end

  class RetriedByHandJob < ApplicationJob
    def perform = executions == 1 && retry_job
  end

  class ExhaustedJob < ApplicationJob
    retry_on(Boom, wait: 0, attempts: 2)
    def perform = raise(Boom)
  end

  class GivesUpJob < ApplicationJob
    retry_on(Boom, wait: 0, attempts: 1) { }
    def perform = raise(Boom)
  end

  class DiscardedJob < ApplicationJob
    discard_on(Boom)
    def perform = raise(Boom, "not needed")
  end

  class NestedJob < ApplicationJob
    def perform = DiscardedJob.perform_now
  end

  class StepsJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }

    def perform
      step(:first) { Event.create!(name: "first") }
      step(:second) { raise Boom if resumptions.zero? }
      step(:third) { }
    end
  end

  class InterruptedJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }

    def perform
      step(:first) { interrupt!(reason: :test) if resumptions.zero? }
    end
  end

  class SecretJob < ApplicationJob
    self.log_arguments = false
    def perform(secret) = Event.create!(name: secret)
  end

  teardown do
    SteamQueue.keep_executions_for = 1.day
    SteamQueue.record_arguments = true
  end

  def outcomes = ExecutionRecord.order(:id).pluck(:outcome)

  test "records what ran, where and when" do
    LimitedJob.set(queue: "reports", priority: 3).perform_later("a")
    batch = SteamQueue::Batch.enqueue { RecordJob.perform_later("b") }
    process_id = nil
    with_worker do |worker|
      wait_until { Job.none? }
      process_id = worker.process_id
    end

    execution = ExecutionRecord.find_by!(job_id: 1)
    assert_equal [ "LimitedJob", "reports", 3, "LimitedJob/a", [ "a" ], 1, "succeeded", nil, process_id ],
      [ execution.job_class, execution.queue, execution.priority, execution.key, execution.payload["arguments"], execution.attempt,
        execution.outcome, execution.error, execution.process_id ]
    assert execution.created_at <= execution.started_at
    assert_operator execution.duration, :>, 0
    assert_equal batch.id, ExecutionRecord.find_by!(job_id: 2).batch_id
  end

  test "each retry, with the error that caused it" do
    job = FlakyJob.perform_later
    drain
    executions = ExecutionRecord.order(:id)
    assert_equal [ [ job.job_id, 1 ], [ job.job_id, 2 ], [ job.job_id, 3 ] ], executions.map { |execution| [ execution.active_job_id, execution.attempt ] }
    assert_equal %w[ retried retried succeeded ], outcomes
    assert_match(/Boom: attempt 1\n.*#{__FILE__}/, executions.first.error)
    assert_nil executions.last.error
  end

  test "retry_job without an error" do
    RetriedByHandJob.perform_later
    drain
    assert_equal %w[ retried succeeded ], outcomes
  end

  test "failed jobs, also once they're retried" do
    ExhaustedJob.perform_later
    drain
    assert_equal %w[ retried failed ], outcomes
    assert_equal Job.sole.error, ExecutionRecord.last.error

    Job.sole.retry!
    drain
    assert_equal %w[ retried failed failed ], outcomes
  end

  test "discarded jobs" do
    DiscardedJob.perform_later
    GivesUpJob.perform_later
    drain(threads: 1)
    assert_equal %w[ discarded discarded ], outcomes
    assert_match(/Boom: not needed/, ExecutionRecord.first.error)
  end

  test "errors of a job run inside another aren't its own" do
    NestedJob.perform_later
    drain
    assert_equal %w[ succeeded ], outcomes
  end

  test "continuations" do
    StepsJob.perform_later
    drain
    assert_equal %w[ retried succeeded ], outcomes
    assert_match(/Boom/, ExecutionRecord.first.error)

    InterruptedJob.perform_later
    drain
    assert_equal %w[ interrupted succeeded ], outcomes.last(2)
    assert_nil ExecutionRecord.third.error
  end

  test "each time that its worker died" do
    RecordJob.perform_later("a")
    ids = 3.times.map do
      SteamQueue::ProcessRecord.register(SecureRandom.uuid).tap do |id|
        Job.claim(id, [ "*" ], 1)
        SteamQueue::ProcessRecord.where(id: id).update_all("last_heartbeat_at = now() - interval '2 minutes'")
        SteamQueue::ProcessRecord.reap(60, 3)
      end
    end
    assert_equal ids.map { |id| [ id, "crashed" ] }, ExecutionRecord.order(:id).pluck(:process_id, :outcome)
    assert Job.sole.failed?
  end

  test "jobs still running when the worker stops" do
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    RecordJob.perform_later("a")
    Job.claim(process_id, [ "*" ], 1)
    SteamQueue::ProcessRecord.release(process_id)
    assert_equal %w[ interrupted ], outcomes
    assert Job.sole.failed?
  end

  test "leaves out the arguments of the jobs that don't log them" do
    SecretJob.perform_later("s3cr3t")
    RecordJob.perform_later("a")
    drain

    secret = ExecutionRecord.find_by!(job_id: 1)
    assert_equal [ SecretJob.name, 1, "succeeded" ], [ secret.job_class, secret.attempt, secret.outcome ]
    assert_not secret.payload.key?("arguments")
    assert_equal [ "a" ], ExecutionRecord.find_by!(job_id: 2).payload["arguments"]
  end

  test "leaves out the arguments also if the worker dies" do
    SecretJob.perform_later("s3cr3t")
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    Job.claim(process_id, [ "*" ], 1)
    SteamQueue::ProcessRecord.release(process_id, crashed: true, max_crashes: 3)
    assert_not ExecutionRecord.sole.payload.key?("arguments")

    drain
    assert_equal [ "s3cr3t" ], Event.names
  end

  test "can leave out the arguments of all the jobs" do
    SteamQueue.record_arguments = false
    FlakyJob.perform_later
    RecordJob.perform_later("a")
    drain
    assert_equal 4, ExecutionRecord.count
    assert ExecutionRecord.all.none? { |execution| execution.payload.key?("arguments") }
  end

  test "can be turned off" do
    SteamQueue.keep_executions_for = nil
    RecordJob.perform_later("a")
    DiscardedJob.perform_later
    ExhaustedJob.perform_later
    drain
    assert_equal 0, ExecutionRecord.count
  end

  test "workers delete the old ones" do
    5.times { RecordJob.perform_later("a") }
    drain
    last = ExecutionRecord.maximum(:id)
    ExecutionRecord.where.not(id: last).update_all(finished_at: 2.days.ago)
    ExecutionRecord.clear(1.day.ago, batch_size: 2)
    assert_equal [ last ], ExecutionRecord.ids

    ExecutionRecord.update_all(finished_at: 2.days.ago)
    with_worker(heartbeat_interval: 0.1) { wait_until { ExecutionRecord.none? } }
  end
end
