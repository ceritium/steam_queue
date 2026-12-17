require "test_helper"

class FailureTest < SteamQueue::TestCase
  class FailingJob < ApplicationJob
    def perform(*) = raise(ArgumentError, "no")
  end

  class RetriedJob < ApplicationJob
    retry_on ArgumentError, wait: 0, attempts: 3
    def perform = raise(ArgumentError, "no")
  end

  class DiscardedJob < ApplicationJob
    discard_on ArgumentError
    def perform = raise(ArgumentError, "no")
  end

  class LeakyJob < ApplicationJob
    def perform = ActiveRecord::Base.lease_connection.begin_transaction
  end

  setup do
    @on_failure = SteamQueue.on_failure
    @failures = Queue.new
    SteamQueue.on_failure = ->(error, job) { @failures << [ error.class, job.job_class, job.state ] }
  end

  teardown { SteamQueue.on_failure = @on_failure }

  def failures = Array.new(@failures.size) { @failures.pop }

  def lose(times)
    times.times do
      process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
      Job.claim(process_id, [ "*" ], 1)
      SteamQueue::ProcessRecord.where(id: process_id).update_all("last_heartbeat_at = now() - interval '1 hour'")
      SteamQueue::ProcessRecord.reap(60)
    end
  end

  test "tells when a job fails" do
    FailingJob.perform_later
    drain
    assert_equal [ [ ArgumentError, "FailureTest::FailingJob", "failed" ] ], failures
  end

  test "only when its retries run out" do
    RetriedJob.perform_later
    drain
    assert_equal [ [ ArgumentError, "FailureTest::RetriedJob", "failed" ] ], failures
  end

  test "not if it's discarded or succeeds" do
    DiscardedJob.perform_later
    RecordJob.perform_later("a")
    drain
    assert_empty failures
  end

  test "also for the errors that don't come from the job" do
    LeakyJob.perform_later
    drain
    assert_equal [ SteamQueue::OpenTransactions::LeftOpen ], failures.map(&:first)
  end

  test "if its worker died" do
    RecordJob.perform_later("a")
    lose 1
    assert_empty failures
    drain
    assert_equal [ SteamQueue::WorkerDied ], failures.map(&:first)
  end

  test "if it killed all its workers" do
    RecordJob.perform_later("a")
    lose 3
    assert_equal [ [ SteamQueue::WorkerDied, "RecordJob", "failed" ] ], failures
  end

  test "a callback that fails is reported with the error of the job, and doesn't stop the worker" do
    SteamQueue.on_failure = ->(*) { raise "broken" }
    reported = Queue.new
    FailingJob.perform_later
    RecordJob.perform_later("a")
    stub(SteamQueue, :report, ->(error) { reported << error.message }) { drain }
    assert_equal [ "broken", "no" ], [ reported.pop, reported.pop ]
    assert_equal [ "a" ], Event.names
    assert_equal 1, Job.failed.count
  end

  test "goes to Rails.error by default" do
    SteamQueue.on_failure = @on_failure
    subscriber = Class.new { def report(error, handled:, context:, **) = (@reports ||= []) << [ error.message, handled, context.slice(:job_id, :job_class) ]; attr_reader :reports }.new
    reporter = ActiveSupport::ErrorReporter.new(subscriber)
    id = FailingJob.perform_later.provider_job_id
    stub(ActiveSupport, :error_reporter, -> { reporter }) { drain }
    assert_equal [ [ "no", false, { job_id: id, job_class: "FailureTest::FailingJob" } ] ], subscriber.reports
  end
end

class SettingsTest < SteamQueue::TestCase
  def warnings
    log = StringIO.new
    original, ActiveJob::Base.logger = ActiveJob::Base.logger, Logger.new(log)
    SteamQueue::Worker.new.send(:warn_about_settings)
    log.string.lines.map { |line| line[/\[SteamQueue\] \S+ \S+/] }
  ensure
    ActiveJob::Base.logger = original
  end

  test "nothing to say about the right settings" do
    assert_empty warnings
  end

  test "warns if jobs aren't enqueued in the transaction" do
    ActiveJob::Base.enqueue_after_transaction_commit = true
    assert_equal [ "[SteamQueue] Jobs aren't" ], warnings
  ensure
    ActiveJob::Base.enqueue_after_transaction_commit = false
  end

  test "warns about the isolation level" do
    Job.transaction do
      Job.lease_connection.execute("SET LOCAL default_transaction_isolation = 'repeatable read'")
      assert_equal [ "[SteamQueue] default_transaction_isolation is" ], warnings
    end
  end
end
