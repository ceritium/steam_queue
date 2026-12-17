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

  # The signal takes a moment to arrive
  KILL = ->(_) { ::Process.kill(:KILL, ::Process.pid); sleep }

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

  def release_dead_processes
    SteamQueue::ProcessRecord.ids.each { |id| SteamQueue::ProcessRecord.release(id, crashed: true) }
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

  test "a job whose worker is killed resumes from the item it was doing" do
    ContinuableJob.hook = ->(item) { ::Process.kill(:KILL, ::Process.pid) if item == 3 }
    StepsJob.perform_later(5)
    ::Process.wait(fork_worker)
    release_dead_processes

    ContinuableJob.hook = nil
    drain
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
    ContinuableJob.hook = ->(_) { ::Process.kill(:KILL, ::Process.pid) }
    AfterStepsJob.perform_later
    ::Process.wait(fork_worker)
    release_dead_processes

    ContinuableJob.hook = nil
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

  class PoisonJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }

    def perform
      step(:items, start: 1) do |step|
        step.advance!
        ::Process.kill(:KILL, ::Process.pid)
      end
    end
  end

  test "a job that kills every worker that resumes it fails at the third one" do
    PoisonJob.perform_later
    deaths = 0
    until Job.failed.any?
      ::Process.wait(fork_worker)
      release_dead_processes
      raise "Too many deaths" if (deaths += 1) > 5
    end
    assert_equal 3, deaths
    assert_match(/died 3 times/, Job.sole.error)
  end

  test "an item isn't repeated nor skipped if saving the cursor fails" do
    failed = false
    ContinuableJob.hook = ->(item) do
      next if item != 3 || failed

      failed = true
      Event.current_transaction.after_commit do
        Event.with_connection { |connection| connection.select_value("SELECT pg_terminate_backend(pg_backend_pid())") rescue nil }
      end
    end
    TransactionalJob.perform_later(6)
    drain
    assert_equal (0...6).map(&:to_s), Event.names
  end

  test "an item whose commit was cut off isn't taken for done, nor for undone" do
    ContinuableJob.hook = ->(item) { Event.current_transaction.after_commit { raise "cut off" } if item == 3 && Event.where(name: "3").one? }
    TransactionalJob.perform_later(6)
    drain
    assert_equal [ *0..3, *3..5 ].map(&:to_s), Event.names
  end

  class CursorJob < ApplicationJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }

    def perform
      step(:items, start: 0) do |step|
        Event.create!(name: "from #{step.cursor}")
        step.advance!
        ContinuableJob.hook&.call(nil)
      end
    end
  end

  test "a job whose worker is killed just after advancing for the first time is resumed" do
    ContinuableJob.hook = ->(_) { ::Process.kill(:KILL, ::Process.pid) }
    CursorJob.perform_later
    ::Process.wait(fork_worker)
    release_dead_processes

    ContinuableJob.hook = nil
    drain
    assert_equal [ "from 0", "from 1" ], Event.names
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

  test "the cursor can be changed in place" do
    failures = [ 2 ]
    ContinuableJob.hook = ->(item) { raise "boom" if failures.delete(item) }
    SameCursorJob.perform_later(5)
    drain
    # Active Job doesn't see that it advanced, so it doesn't resume it
    Job.sole.retry!
    drain
    assert_equal (0...5).map(&:to_s), Event.names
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

  test "a job whose worker is killed before it advances fails" do
    ContinuableJob.hook = KILL
    TransactionalJob.perform_later(5)
    ::Process.wait(fork_worker)
    release_dead_processes
    ContinuableJob.hook = nil
    drain
    assert_match(/WorkerDied/, Job.sole.error)
    assert_empty Event.names

    Job.sole.retry!
    drain
    assert_equal (0...5).map(&:to_s), Event.names
  end

  test "so does one that advanced only in a previous execution" do
    reached = Thread::Queue.new
    ContinuableJob.hook = ->(item) { reached << item; sleep 0.02 }
    TransactionalJob.perform_later(50)
    with_worker { reached.pop }
    advanced = Event.count

    ContinuableJob.hook = KILL
    ::Process.wait(fork_worker)
    release_dead_processes
    ContinuableJob.hook = nil
    drain
    assert_match(/WorkerDied/, Job.sole.error)
    assert_equal advanced, Event.count
  end

  test "works outside a worker" do
    StepsJob.perform_now(2)
    assert_equal [ "first", "0", "1", "last" ], Event.names
  end

  test "advancing inside a transaction raises outside a worker too" do
    assert_raises(ActiveJob::Continuation::CheckpointError) { InTransactionJob.new.tap { |job| job.arguments = [ "cursor" ] }.perform("cursor") }
  end
end
