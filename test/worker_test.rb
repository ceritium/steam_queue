require "test_helper"

module WorkerTests
  extend ActiveSupport::Concern

  Job = SteamQueue::Job

  class FailingJob < ApplicationJob
    limits_concurrency key: "x"
    def perform = raise("bad \xFF\0 bytes".b)
  end

  class RetriedJob < ApplicationJob
    limits_concurrency key: "x"
    retry_on ArgumentError, wait: 0, attempts: 3
    def perform
      Event.create!(name: "attempt #{executions}")
      raise ArgumentError if executions < 3
    end
  end

  class SleepJob < ApplicationJob
    def perform(name, seconds)
      Event.create!(name: "#{name} started")
      sleep seconds
      Event.create!(name: "#{name} finished")
    end
  end

  included do
    test "runs jobs, including those that become due" do
      RecordJob.perform_later("now")
      RecordJob.set(wait: 0.5).perform_later("later")
      LimitedJob.set(wait: 0.2).perform_later("limited")
      drain(**pool)
      assert_equal %w[ later limited now ], Event.names.sort
    end

    test "runs jobs by priority" do
      [ 5, 1, 3 ].each { |priority| RecordJob.set(priority: priority).perform_later(priority.to_s) }
      drain(**pool(1))
      assert_equal %w[ 1 3 5 ], Event.names
    end

    test "only runs jobs from its queues" do
      RecordJob.set(queue: :other).perform_later("other")
      RecordJob.set(queue: :mailers).perform_later("mailers")
      with_worker(queues: [ :default, :mailers ], **pool) { wait_until { Event.any? } and sleep 0.1 }
      assert_equal %w[ mailers ], Event.names
      assert_equal %w[ ready ], states
    end

    test "a failed job keeps its error, frees its slot and can be retried" do
      2.times { FailingJob.perform_later }
      with_worker(**pool) do
        wait_until { states == %w[ failed failed ] }
        assert_match(/\ARuntimeError: bad/, Job.first.error)
        assert_match(/worker_test\.rb/, Job.first.error)
      end

      Job.first.retry!
      assert_equal %w[ arriving failed ], states
    end

    test "retry_on enqueues the job again under the same limit" do
      RetriedJob.perform_later
      drain(**pool)
      assert_equal [ "attempt 1", "attempt 2", "attempt 3" ], Event.names
    end

    test "stopping waits for running jobs and leaves the rest" do
      SleepJob.perform_later("a", 0.3)
      with_worker(**pool(1)) do
        wait_until { Event.any? }
        RecordJob.perform_later("b")
      end
      assert_equal [ "a started", "a finished" ], Event.names
      assert_equal %w[ ready ], states
      assert_equal 0, SteamQueue::ProcessRecord.count
    end

    test "stopping past the timeout kills running jobs" do
      SleepJob.perform_later("a", 30)
      with_worker(shutdown_timeout: 0.1, **pool) { wait_until { Event.any? } }
      assert_equal [ "a started" ], Event.names
      assert_equal [ [ "ready", 5 ] ], Job.pluck(:state, :interruption)
      assert_equal 0, SteamQueue::ProcessRecord.count
    end

    test "a pruned worker registers again, but the jobs that it was running fail" do
      SleepJob.perform_later("a", 0.5)
      with_worker(heartbeat_interval: 0.1, **pool) do |worker|
        wait_until { Event.any? }
        pruned = worker.process_id
        SteamQueue::Functions.call("steam_queue_release(?, true, true)::text", pruned)
        wait_until { worker.process_id != pruned }
        wait_until { Event.exists?(name: "a finished") && Job.failed.any? }
      end
      assert_match(/WorkerDied/, Job.sole.error)
    end

    test "claims whose response was lost are released" do
      RecordJob.perform_later("a")
      with_worker(queues: "none", heartbeat_interval: 0.2, **pool) do |worker|
        wait_until { worker.process_id }
        Job.claim(worker.process_id, [ "*" ], 1)
        assert_equal %w[ running ], states
        wait_until { states == %w[ ready ] }
      end
    end

    test "keeps trying to finish a job while the database fails" do
      RecordJob.perform_later("a")
      failures = 3
      flaky = Job.method(:finish).to_proc
      Job.singleton_class.alias_method(:original_finish, :finish)
      Job.singleton_class.silence_redefinition_of_method(:finish)
      Job.define_singleton_method(:finish) do |*args, **options|
        raise ActiveRecord::ConnectionFailed, "down" if (failures -= 1) >= 0
        flaky.call(*args, **options)
      end
      drain(**pool)
      assert_equal %w[ a ], Event.names
    ensure
      Job.singleton_class.silence_redefinition_of_method(:finish)
      Job.singleton_class.alias_method(:finish, :original_finish)
    end
  end
end

class ThreadWorkerTest < SteamQueue::TestCase
  include WorkerTests

  def pool(size = 3) = { threads: size }
end

class FiberWorkerTest < SteamQueue::TestCase
  include WorkerTests

  def pool(size = 3) = { fibers: size }

  test "runs many more jobs at once than it has connections" do
    100.times { |i| SleepJob.perform_later(i, 0.5) }
    started = Time.now
    drain(**pool(100))
    assert_operator Time.now - started, :<, 5
    assert_equal 200, Event.count
  end

  test "requires fiber isolation" do
    ActiveSupport::IsolatedExecutionState.isolation_level = :thread
    assert_raises(ArgumentError) { SteamQueue::Worker.new(fibers: 1).run }
  ensure
    ActiveSupport::IsolatedExecutionState.isolation_level = :fiber
  end
end

class CrashTest < SteamQueue::TestCase
  test "admits one full batch after another, and rests after the last one" do
    sizes = [ SteamQueue::Worker::BATCH_SIZE ] * 2 + [ 1 ]
    admissions = 0
    ready = false
    stub(Job, :pending?, -> { ready }) do
      stub(Job, :admit, ->(_) { admissions += 1; sizes.shift || 0 }) do
        with_worker do |worker|
          worker.define_singleton_method(:backing_off) { |schedule, &look| look.call.tap { schedule.call(now + 30) } }
          ready = true
          wait_until { admissions == 3 }
          sleep 0.5
          assert_equal 3, admissions
        end
      end
    end
  end

  test "looks for jobs soon after a wake-up that came too early, but only once" do
    looks = Concurrent::Array.new
    pause = nil
    looking = ->(name, seconds) do
      original = Job.method(name)
      ->(*args, **options) do
        looks << (options.any? ? :new_ones : name)
        pause = seconds
        original.call(*args, **options)
      end
    end
    # So that it's never time for both at once
    stub(Job, :admit, looking.(:admit, 0.1)) do
      stub(Job, :claim, looking.(:claim, 0.17)) do
        with_worker(polling_interval: 30, heartbeat_interval: 30) do |worker|
          worker.instance_variable_set(:@next_sweep, Float::INFINITY)
          # Whatever the machine takes to look
          worker.define_singleton_method(:backing_off) { |schedule, &look| look.call.tap { schedule.call(now + pause) } }
          drained = -> { size = looks.size; sleep 0.5; size == looks.size }
          wait_until(&drained)
          RecordJob.perform_later("a")
          worker.instance_variable_get(:@wake) << true
          wait_until { Event.any? }
          wait_until(&drained)

          looks.clear
          worker.instance_variable_get(:@wake) << true
          wait_until { looks.include?(:claim) }
          worker.instance_variable_get(:@wake) << true
          sleep 1
          assert_equal({ admit: 2, claim: 2 }, looks.tally.except(:new_ones))
        end
      end
    end
  end

  # What the worker does to look for jobs while the block runs
  def looks(**options)
    looks = Concurrent::Array.new
    counting = ->(name) { Job.method(name).then { |original| ->(*args, **extra) { looks << name; original.call(*args, **extra) } } }
    stub(Job, :pending?, counting.(:pending?)) do
      stub(Job, :admit, counting.(:admit)) do
        stub(Job, :claim, counting.(:claim)) do
          with_worker(**options) do
            wait_until { looks.any? }
            sleep 0.2
            looks.clear
            yield
          end
        end
      end
    end
    looks.tally
  end

  test "an idle worker only asks whether there are jobs" do
    RecordJob.set(wait: 1.hour).perform_later("later")
    LimitedJob.perform_later("a")
    Job.admit(10)
    LimitedJob.perform_later("a")
    Job.admit(10)
    Job.ready.update_all(state: :failed)
    assert_equal %w[ scheduled failed blocked ], states
    looks = looks(polling_interval: 0.05) { sleep 1 }
    assert_equal [ :pending? ], looks.keys
    assert_includes 10..21, looks[:pending?]
  end

  test "heartbeats and recurring tasks that aren't due don't make it look for jobs" do
    recurring = { "task" => { "class" => "RecordJob", "args" => "a", "schedule" => "every year" } }
    assert_empty looks(polling_interval: 30, heartbeat_interval: 0.1, recurring:) { sleep 2.5 }
  end

  test "runs what the recurring tasks and the maintenance leave ready without waiting for the next poll" do
    recurring = { "task" => { "class" => "RecordJob", "args" => "recurring", "schedule" => "every year" } }
    with_worker(polling_interval: 30, heartbeat_interval: 0.3, alive_threshold: 1, recurring:) do
      wait_until { SteamQueue::Recurring::Record.exists? }
      sleep 0.2
      SteamQueue::Recurring::Record.update_all("next_run_at = now() - interval '1 second'")
      wait_until(3) { Event.exists?(name: "recurring") }

      process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
      RepeatableJob.perform_later("reaped")
      Job.claim(process_id, [ "*" ], 1)
      SteamQueue::ProcessRecord.where(id: process_id).update_all("last_heartbeat_at = now() - interval '1 minute'")
      wait_until(3) { Event.exists?(name: "reaped") }
    end
  end

  test "rejects intervals that aren't numbers" do
    { polling_interval: nil, shutdown_timeout: "60", heartbeat_interval: -1 }.each do |name, value|
      assert_raises(ArgumentError, name.to_s) { SteamQueue::Worker.new(name => value) }
    end
  end

  test "each worker is given up for dead after its own threshold" do
    patient, default = [ 300, nil ].map { |alive_threshold| SteamQueue::ProcessRecord.register(SecureRandom.uuid, alive_threshold:) }
    SteamQueue::ProcessRecord.update_all("last_heartbeat_at = now() - interval '2 minutes'")
    3.times { SteamQueue::ProcessRecord.reap(60) }
    assert_equal [ patient ], SteamQueue::ProcessRecord.ids - [ default ]
    assert_not SteamQueue::ProcessRecord.exists?(default)
  end

  test "a dead worker's jobs go back to ready with their slot" do
    2.times { LimitedJob.perform_later("a") }
    Job.admit(10)
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    assert_equal 1, Job.claim(process_id, [ "*" ], 10).size
    assert_not SteamQueue::ProcessRecord.reap(60)

    SteamQueue::ProcessRecord.where(id: process_id).update_all("last_heartbeat_at = now() - interval '61 seconds'")
    assert SteamQueue::ProcessRecord.reap(60)
    assert_empty Job.claim(process_id, [ "*" ], 10)
    assert_equal %w[ ready blocked ], states
  end

  test "a dead worker that left a job locked doesn't block the others" do
    %w[ locked free ].each do |name|
      RepeatableJob.perform_later(name)
      Job.claim(SteamQueue::ProcessRecord.register(SecureRandom.uuid), [ "*" ], 1)
    end
    SteamQueue::ProcessRecord.update_all("last_heartbeat_at = now() - interval '1 hour'")

    locked, unlock = Thread::Queue.new, Thread::Queue.new
    transaction = Thread.new { Job.transaction { Job.lock.find(1); locked << true; unlock.pop } }
    locked.pop
    with_worker(heartbeat_interval: 0.1, alive_threshold: 30) do
      RecordJob.perform_later("new")
      wait_until(20) { Event.count == 2 }
      assert_equal [ "free", "new" ], Event.names.sort
      unlock << true
      wait_until { Event.count == 3 }
    end
  ensure
    unlock << true
    transaction.join
  end
end
