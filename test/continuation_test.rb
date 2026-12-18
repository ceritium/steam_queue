require "test_helper"
require "active_job/continuable"

class ContinuationTest < SteamQueue::TestCase
  class ContinuableJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }
    cattr_accessor :hook
    private def hook!(item) = hook&.call(item)
  end

  class StepsJob < ContinuableJob
    def perform(items)
      step(:first) { Event.create!(name: "first") }
      step(:items, start: 0) do |step|
        (step.cursor...items).each do |item|
          Event.create!(name: item.to_s)
          hook!(item)
          step.advance!
        end
      end
      step(:last) { Event.create!(name: "last") }
    end
  end

  class TransactionalJob < ContinuableJob
    def perform(items)
      step(:items, start: 0) do |step|
        (step.cursor...items).each do |item|
          Event.transaction do
            Event.create!(name: item.to_s)
            hook!(item)
          end
          step.advance!
        end
      end
    end
  end

  class SameCursorJob < ContinuableJob
    def perform(items)
      step(:items, start: [ 0 ]) do |step|
        cursor = step.cursor
        while cursor[0] < items
          item = cursor[0]
          Event.transaction do
            Event.create!(name: item.to_s)
            hook!(item)
          end
          cursor[0] += 1
          step.set!(cursor)
        end
      end
    end
  end

  class RetriedJob < StepsJob
    retry_on SteamQueue::WorkerDied, wait: 0, attempts: 5
  end

  setup { ContinuableJob.hook = nil }

  def fork_worker(**options)
    ActiveRecord::Base.connection_handler.clear_all_connections!
    fork do
      $stderr.reopen(File::NULL)
      SteamQueue::Worker.new(polling_interval: 0.02, **options).run
    ensure
      exit!
    end
  end

  # Runs the next job in a worker that the hook kills, and leaves the job to another one
  def kill_worker(at = nil)
    # The signal takes a moment to arrive
    ContinuableJob.hook = ->(item) { ::Process.kill(:KILL, ::Process.pid) && sleep if item == at }
    ::Process.wait(fork_worker)
    ContinuableJob.hook = nil
    SteamQueue::ProcessRecord.ids.each { |id| SteamQueue::ProcessRecord.release(id, crashed: true) }
    drain
  end

  test "a stopping worker interrupts the job, and another one resumes it" do
    reached = Thread::Queue.new
    ContinuableJob.hook = ->(item) { reached << item; sleep 0.02 }
    StepsJob.perform_later(50)
    with_worker { reached.pop }
    assert Event.count < 50
    assert_equal 1, Job.count

    drain
    assert_equal [ "first", *0...50, "last" ].map(&:to_s), Event.names
  end

  test "a job that's interrupted stays in its batch" do
    reached = Thread::Queue.new
    ContinuableJob.hook = ->(item) { reached << item; sleep 0.02 }
    batch = SteamQueue::Batch.enqueue(on_success: RecordJob.new("success")) { StepsJob.perform_later(20) }
    with_worker { reached.pop }
    assert_not batch.reload.finished?
    drain
    assert_equal [ "last", "success" ], Event.names.last(2)
    assert_equal 1, batch.reload.total_jobs
  end

  test "a job whose worker is killed fails, and goes on from the item it was doing when it's retried" do
    StepsJob.perform_later(5)
    kill_worker(3)
    assert_match(/WorkerDied/, Job.sole.error)
    assert_equal [ "first", *0..3 ].map(&:to_s), Event.names

    Job.sole.retry!
    drain
    assert_equal [ "first", *0..3, *3..4, "last" ].map(&:to_s), Event.names
  end

  test "or by itself, if it has a retry_on" do
    RetriedJob.perform_later(5)
    kill_worker(3)
    assert_equal [ "first", *0..3, *3..4, "last" ].map(&:to_s), Event.names
  end

  class AfterStepsJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }

    def perform
      step(:charge) { Event.create!(name: "charge") }
      ContinuableJob.hook&.call(nil)
      Event.create!(name: "end")
    end
  end

  test "a step that ended isn't repeated if the worker is killed in the code after it" do
    AfterStepsJob.perform_later
    kill_worker
    Job.sole.retry!
    drain
    assert_equal %w[ charge end ], Event.names
  end

  class InTransactionJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }
    retry_on StandardError, wait: 0, attempts: 4

    def perform(what)
      Event.transaction { step(:first) { Event.create!(name: "first") } } if what == "step"
      step(:items, start: 0) do |step|
        Event.transaction { Event.create!(name: step.cursor.to_s); step.advance! } while step.cursor < 3
      end
    end
  end

  test "steps can't run nor advance inside a transaction, and nothing is skipped when they're retried" do
    %w[ step cursor ].each do |what|
      InTransactionJob.perform_later(what)
      drain
      assert_match(/CheckpointError/, Job.sole.error)
      assert_empty Event.names
      Job.delete_all
    end
  end

  class WrappedJob < ApplicationJob
    around_perform { |_, block| Event.transaction { block.call } }
    include ActiveJob::Continuable

    def perform = step(:first) { Event.create!(name: "first") }
  end

  test "nor in a job that runs whole in a transaction" do
    WrappedJob.perform_later
    drain
    assert_match(/CheckpointError/, Job.sole.error)
    assert_empty Event.names
  end

  [ true, false ].each do |applied|
    test "an item isn't repeated nor skipped if saving the cursor fails #{applied ? "after" : "before"} it's applied" do
      fail_next, failures = false, 0
      writing = Job.method(:writing)
      save = ->(&block) do
        next writing.call(&block) unless fail_next

        fail_next = false
        failures += 1
        writing.call(&block) if applied
        raise ActiveRecord::ConnectionFailed, "lost"
      end
      ContinuableJob.hook = ->(item) { fail_next = item == 3 }
      TransactionalJob.perform_later(6)
      stub(Job, :writing, save) { drain }
      assert_equal 1, failures
      assert_equal (0...6).map(&:to_s), Event.names
    end
  end

  test "an item whose commit was cut off is repeated" do
    ContinuableJob.hook = ->(item) { Event.current_transaction.after_commit { raise "cut off" } if item == 3 && Event.where(name: "3").one? }
    TransactionalJob.perform_later(6)
    drain
    assert_equal [ *0..3, *3..5 ].map(&:to_s), Event.names
  end

  class DyingItemJob < TransactionalJob
    cattr_accessor :died

    def perform(items)
      step(:items, start: 0) do |step|
        while step.cursor < items
          process(step.cursor)
          step.advance!
        end
      end
    end

    def process(item)
      Event.transaction do
        Event.create!(name: item.to_s)
        Thread.exit if item == 2 && !died
      end
    ensure
      # So the thread isn't killed in the end
      return if item == 2 && !died && self.class.died = true
    end
  end

  test "an item that was rolled back because the job killed its thread isn't skipped" do
    DyingItemJob.died = false
    DyingItemJob.perform_later(5)
    drain
    assert_match(/ThreadKilled|Lost/, Job.sole.error)
    Job.sole.retry!
    drain
    assert_equal (0...5).map(&:to_s), Event.names
  end

  test "an interruption repeats nothing" do
    reached = Thread::Queue.new
    ContinuableJob.hook = ->(item) { reached << item; sleep 0.02 }
    TransactionalJob.perform_later(30)
    with_worker { reached.pop }
    assert_equal 1, Job.count
    drain
    assert_equal (0...30).map(&:to_s), Event.names
  end

  test "an error repeats only its own item" do
    failures = [ 3 ]
    ContinuableJob.hook = ->(item) { raise "boom" if failures.delete(item) }
    TransactionalJob.perform_later(6)
    drain
    assert_equal (0...6).map(&:to_s), Event.names
  end

  test "the cursor can be changed in place, also after the job is resumed" do
    failures = [ 2, 4 ]
    ContinuableJob.hook = ->(item) { raise "boom" if failures.delete(item) }
    SameCursorJob.perform_later(6)
    2.times do
      drain
      # Active Job doesn't see that it advanced, so it doesn't resume it
      Job.sole.retry!
    end
    drain
    assert_equal (0...6).map(&:to_s), Event.names
  end

  class RetryThenGoOnJob < ContinuableJob
    def perform(items)
      step(:items, start: 0) do |step|
        while step.cursor < items
          Event.create!(name: step.cursor.to_s)
          retry_job(wait: 0) if step.cursor == 1 && executions == 1
          hook!(step.cursor)
          step.advance!
        end
      end
    end
  end

  test "if a job is retried halfway and then interrupted, the last one counts" do
    reached = Thread::Queue.new
    ContinuableJob.hook = ->(item) { (reached << item) && sleep(0.1) if item == 4 }
    RetryThenGoOnJob.perform_later(8)
    with_worker { reached.pop }
    assert_equal [ "items", 5 ], Job.sole.payload.dig("continuation", "current")
    drain
    assert_equal (0...8).map(&:to_s), Event.names
  end

  class ChildTaskJob < ContinuableJob
    def perform(items)
      step(:items, start: 0) do |step|
        while step.cursor < items
          Async { Event.create!(name: step.cursor.to_s); hook!(step.cursor); step.advance! }.wait
        end
      end
    end
  end

  test "a job that advances in another fiber saves its progress" do
    saved = []
    ContinuableJob.hook = ->(_) { saved << Job.sole.payload.dig("continuation", "current") }
    ChildTaskJob.perform_later(3)
    drain(fibers: 2)
    assert_equal [ nil, [ "items", 1 ], [ "items", 2 ] ], saved
  end

  test "and it can be given to another worker without stopping this one" do
    ContinuableJob.hook = ->(item) { Thread.new { Job.update_all(process_id: 0) }.join if item == 2 }
    ChildTaskJob.perform_later(6)
    with_worker(fibers: 2) do
      wait_until { Event.count == 3 }
      RecordJob.perform_later("other")
      wait_until { Event.names.include?("other") }
    end
    assert_equal %w[ 0 1 2 other ], Event.names
  end

  test "an error in the same item again fails the job with its progress" do
    ContinuableJob.hook = ->(item) { raise "boom" if item == 3 }
    TransactionalJob.perform_later(6)
    with_worker { wait_until { Job.failed.any? } }
    assert_match(/boom/, Job.sole.error)

    ContinuableJob.hook = nil
    Job.sole.retry!
    drain
    assert_equal (0...6).map(&:to_s), Event.names
  end

  test "a job given to another worker stops at its next checkpoint" do
    ContinuableJob.hook = ->(item) { Thread.new { Job.update_all(process_id: 0) }.join if item == 2 }
    StepsJob.perform_later(3)
    with_worker { wait_until { Event.count == 4 }; sleep 0.1 }
    assert_not_includes Event.names, "last"
  end

  class PollingJob < ContinuableJob
    def perform
      step(:poll) { |step| 5.times { |time| Event.create!(name: time.to_s); hook!(time); step.checkpoint! } }
    end
  end

  test "even if it has no progress to save" do
    ContinuableJob.hook = ->(time) { Thread.new { Job.update_all(process_id: 0) }.join if time == 1 }
    PollingJob.perform_later
    with_worker { wait_until { Event.count == 2 }; sleep 0.1 }
    assert_equal %w[ 0 1 ], Event.names
  end

  test "works outside a worker" do
    StepsJob.perform_now(2)
    assert_equal [ "first", "0", "1", "last" ], Event.names
  end

  test "advancing inside a transaction raises outside a worker too" do
    assert_raises(ActiveJob::Continuation::CheckpointError) { InTransactionJob.new.tap { |job| job.arguments = [ "cursor" ] }.perform("cursor") }
  end
end
