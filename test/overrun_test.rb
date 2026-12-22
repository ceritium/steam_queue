require "test_helper"

class OverrunTest < SteamQueue::TestCase
  GATE = Queue.new
  NOTICES = Queue.new

  class OverrunJob < ApplicationJob
    include SteamQueue::Overrun

    overruns_after 0.1.seconds
    on_overrun { |job, overrun| NOTICES << [ job, overrun, Thread.current ] }
  end

  class HangingJob < OverrunJob
    limits_concurrency key: ->(key) { key }

    def perform(key) = hang_here

    private
      def hang_here = GATE.pop
  end

  class SpinningJob < OverrunJob
    def perform = (nil until Event.exists?(name: "stop"))
  end

  class PatientJob < HangingJob
    overruns_after nil
  end

  class DefaultJob < ApplicationJob
    include SteamQueue::Overrun
    overruns_after 0.1
    def perform = GATE.pop
  end

  class BrokenJob < DefaultJob
    on_overrun { |_job, _overrun| raise NotImplementedError, "broken" }
  end

  class StuckNoticeJob < DefaultJob
    on_overrun { |_job, _overrun| (NOTICES << :stuck) && sleep }
  end

  class RetriedJob < OverrunJob
    retry_on ArgumentError, wait: 0, attempts: 4

    def perform
      Event.create!(name: "run")
      sleep 0.06
      raise ArgumentError if executions < 4
    end
  end

  class CopyJob < OverrunJob
    def perform
      ActiveJob::Base.deserialize(serialize.merge("job_class" => "OverrunTest::PatientJob"))
      GATE.pop
    end
  end

  setup { [ GATE, NOTICES ].each(&:clear) }

  # Many heartbeats, so that a second notice would be seen
  def with_worker(heartbeat_interval: 0.02, **options) = super

  def finish(jobs = 1)
    jobs.times { GATE << true }
    wait_until { Job.none? }
  end

  { "thread" => { threads: 2 }, "fiber" => { fibers: 2 } }.each do |kind, options|
    test "tells once that a job is still running, and where its #{kind} is" do
      HangingJob.perform_later("a")
      RecordJob.perform_later("b")
      with_worker(**options) do
        job, overrun, thread = Timeout.timeout(10) { NOTICES.pop }
        assert_equal [ HangingJob, Job.sole.id, "OverrunTest::HangingJob/a" ], [ job.class, job.provider_job_id, overrun.key ]
        assert_operator overrun.running_for, :>=, 0.1
        assert_match(/OverrunTest::HangingJob #{Job.sole.id} has been running for [\d.]+ s, holding the key/, overrun.message)
        assert_match(/hang_here/, overrun.backtrace.first(6).join)
        assert_not_includes [ nil, "steam_queue-watchdog", "steam_queue-0", "steam_queue-1", "steam_queue-reactor" ], thread.name || "none"

        sleep 0.2
        assert_empty NOTICES
        assert Job.sole.running?
        finish
      end
      assert_equal %w[ succeeded succeeded ], SteamQueue::ExecutionRecord.pluck(:outcome)
    end
  end

  test "tells about a job that hogs the only thread of the fibers" do
    SpinningJob.perform_later
    with_worker(fibers: 2) do
      _, overrun, = Timeout.timeout(10) { NOTICES.pop }
      assert_match(/SpinningJob#perform|in [`']perform/, overrun.backtrace.join("\n"))
      Event.create!(name: "stop")
      wait_until { Job.none? }
    end
  end

  test "a class can have another limit, or none" do
    [ PatientJob, HangingJob ].each { |job| job.perform_later("a") }
    with_worker do
      job, = Timeout.timeout(10) { NOTICES.pop }
      assert_instance_of HangingJob, job
      sleep 0.2
      assert_empty NOTICES
      finish 2
    end
  end

  test "each execution counts from zero" do
    RetriedJob.perform_later
    with_worker { wait_until { Job.none? } }
    assert_equal 4, Event.count
    assert_empty NOTICES
  end

  test "a copy of the job that it makes doesn't take its place" do
    CopyJob.perform_later
    with_worker do
      job, = Timeout.timeout(10) { NOTICES.pop }
      assert_instance_of CopyJob, job
      finish
    end
  end

  test "goes to Rails.error by default" do
    subscriber = Class.new { def report(error, handled:, context:, **) = (@reports ||= Queue.new) << [ error, handled, context ]; def reports = @reports ||= Queue.new }.new
    reporter = ActiveSupport::ErrorReporter.new(subscriber)
    id = DefaultJob.perform_later.provider_job_id
    stub(ActiveSupport, :error_reporter, -> { reporter }) do
      with_worker do
        error, handled, context = Timeout.timeout(10) { subscriber.reports.pop }
        assert_equal [ SteamQueue::Overrun::StillRunning, true ], [ error.class, handled ]
        assert_equal({ job_id: id, job_class: "OverrunTest::DefaultJob" }, context.slice(:job_id, :job_class))
        finish
      end
    end
  end

  test "a callback that fails is reported along with the job" do
    reported = Queue.new
    BrokenJob.perform_later
    stub(SteamQueue, :report, ->(error, **) { reported << error.class }) do
      with_worker do
        assert_equal [ NotImplementedError, SteamQueue::Overrun::StillRunning ], Array.new(2) { Timeout.timeout(10) { reported.pop } }
        finish
      end
    end
  end

  test "a callback that hangs doesn't stop the worker, nor the notices of the next jobs" do
    StuckNoticeJob.perform_later
    with_worker do
      assert_equal :stuck, Timeout.timeout(10) { NOTICES.pop }
      HangingJob.perform_later("a")
      assert_instance_of HangingJob, Timeout.timeout(10) { NOTICES.pop }.first
      finish 2
    end
  end

  test "rejects a limit that isn't a positive number, and a missing block" do
    [ 0, -1, "10", false ].each { |limit| assert_raises(ArgumentError) { Class.new(OverrunJob) { overruns_after limit } } }
    assert_raises(ArgumentError) { Class.new(OverrunJob) { on_overrun } }
  end
end
