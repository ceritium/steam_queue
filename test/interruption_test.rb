require "test_helper"

class InterruptionTest < SteamQueue::TestCase
  class GenericRetryJob < RecordJob
    retry_on StandardError, wait: 0
  end

  class LimitedRetryJob < RecordJob
    retry_on SteamQueue::WorkerDied, wait: 0, attempts: 2
  end

  class DiscardJob < RecordJob
    discard_on(SteamQueue::Interrupted) { |job, error| Event.create!(name: "#{job.arguments.first} #{error.class}") }
  end

  class RescueJob < RecordJob
    rescue_from(SteamQueue::WorkerStopped) { |error| Event.create!(name: error.message) }
  end

  class RetryArgumentsJob < ApplicationJob
    retry_on ActiveJob::DeserializationError, wait: 0

    def perform(date) = Event.create!(name: date.to_s)
  end

  # Claims the next job and leaves it halfway
  def interrupt(crashed:)
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    Job.claim(process_id, [ "*" ], 1)
    SteamQueue::ProcessRecord.release(process_id, crashed:)
  end

  test "fails by default, without running the job" do
    RecordJob.perform_later("a")
    interrupt(crashed: false)
    drain
    assert_empty Event.names
    assert_equal [ "failed", "SteamQueue::WorkerStopped: The worker stopped while running this job\n" ], Job.pick(:state, :error)

    Job.sole.retry!
    drain
    assert_equal [ "a" ], Event.names
  end

  test "a generic retry_on doesn't repeat it" do
    GenericRetryJob.perform_later("a")
    interrupt(crashed: true)
    drain
    assert_empty Event.names
    assert Job.sole.failed?
  end

  test "failing to load its arguments doesn't repeat it" do
    RetryArgumentsJob.perform_later(Date.new(2026))
    interrupt(crashed: true)
    stub(ActiveJob::Serializers::DateSerializer.instance, :deserialize, ->(_) { raise "connection lost" }) do
      with_worker { wait_until { Job.where.not(state: :failed).none? } }
    end
    assert_match(/\ASteamQueue::WorkerDied/, Job.sole.error)
  end

  test "the job can be retried, up to a number of attempts" do
    LimitedRetryJob.perform_later("a")
    interrupt(crashed: true)
    drain
    assert_equal [ "a" ], Event.names

    LimitedRetryJob.perform_later("b")
    interrupt(crashed: true)
    handle_one
    interrupt(crashed: true)
    drain
    assert_equal [ "a" ], Event.names
    assert Job.sole.failed?
  end

  test "or only for one of the reasons" do
    LimitedRetryJob.perform_later("a")
    interrupt(crashed: false)
    drain
    assert_empty Event.names
    assert_match(/WorkerStopped/, Job.sole.error)
  end

  test "or discarded, or handled in any other way" do
    DiscardJob.perform_later("a")
    interrupt(crashed: true)
    drain
    RescueJob.perform_later("b")
    interrupt(crashed: false)
    drain
    assert_equal [ "a SteamQueue::WorkerDied", "The worker stopped while running this job" ], Event.names
    assert_empty Job.all
  end

  test "keeps its batch" do
    batch = SteamQueue::Batch.enqueue(on_success: RecordJob.new("success")) { RepeatableJob.perform_later("a") }
    interrupt(crashed: true)
    drain
    assert_equal [ "a", "success" ], Event.names
    assert batch.reload.succeeded?
  end

  test "gives its slot once it's handled" do
    2.times { LimitedJob.perform_later("a") }
    Job.admit(10)
    interrupt(crashed: true)
    assert_equal %w[ ready blocked ], states
    drain
    assert_equal %w[ failed ], states
    assert_equal 1, Event.count
  end

  test "a job that keeps killing its workers without running fails" do
    2.times { LimitedJob.perform_later("a") }
    Job.admit(10)
    3.times { interrupt(crashed: true) }
    assert_equal %w[ failed ready ], states
    assert_match(/died 3 times/, Job.first.error)
  end

  test "but not if that worker was only stopped" do
    RecordJob.perform_later("a")
    interrupt(crashed: true)
    interrupt(crashed: false)
    drain
    assert_match(/WorkerDied/, Job.sole.error)
    assert_equal %w[ crashed ], SteamQueue::ExecutionRecord.pluck(:outcome)
  end

  # Runs what another worker would do with the interrupted job, which enqueues its retry, but not the retry
  def handle_one
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    worker = SteamQueue::Worker.new
    Job.claim(process_id, [ "*" ], 1).each do |id, payload, batch_id, batch_callback, _, interruption, advanced|
      worker.send(:perform, id, process_id, payload, batch_id, batch_callback, interruption, advanced)
    end
  end
end
