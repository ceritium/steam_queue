require "test_helper"

class BatchTest < SteamQueue::TestCase
  Batch = SteamQueue::Batch

  class CallbackJob < ApplicationJob
    def perform(name)
      batch = Batch.current
      Event.create!(name: "#{name} #{batch.completed_jobs}/#{batch.total_jobs} failed=#{batch.failed_jobs} #{batch.metadata[:user]}".strip)
    end
  end

  class FailingJob < ApplicationJob
    cattr_accessor :broken, default: true
    def perform = broken && raise("boom")
  end

  class RetriedJob < ApplicationJob
    retry_on(RuntimeError, wait: 0, attempts: 3)
    def perform = executions < 3 ? raise("boom") : Event.create!(name: "done")
  end

  class AddingJob < ApplicationJob
    def perform(depth)
      Event.create!(name: "job")
      Batch.current.add { 2.times { AddingJob.perform_later(depth - 1) } } if depth.positive?
    end
  end

  class WaitingJob < ApplicationJob
    cattr_accessor :gate, default: Thread::Queue.new
    def perform = gate.pop
  end

  class DeferredJob < ApplicationJob
    self.enqueue_after_transaction_commit = true
    def perform = nil
  end

  class ConditionalJob < ApplicationJob
    before_enqueue { |job| throw :abort if job.arguments.first.fetch(:skip) }
    def perform(_) = Event.create!(name: "callback")
  end

  setup { FailingJob.broken = true }

  test "the callbacks of a callback job have its arguments" do
    Batch.enqueue(on_success: ConditionalJob.new({ skip: false }), on_finish: ConditionalJob.new({ skip: true })) { RecordJob.perform_later("a") }
    drain
    assert_equal %w[ a callback ], Event.names
  end

  def callbacks = { on_success: CallbackJob.new("success"), on_failure: CallbackJob.new("failure"), on_finish: CallbackJob.new("finish") }

  test "enqueues the callbacks when all the jobs finish" do
    batch = Batch.enqueue(**callbacks, metadata: { user: "ana" }) { 3.times { |i| RecordJob.perform_later(i.to_s) } }
    assert_equal [ 3, 3, 0, 0 ], [ batch.total_jobs, batch.pending_jobs, batch.completed_jobs, batch.failed_jobs ]

    drain
    assert_equal [ "0", "1", "2" ], Event.names.first(3).sort
    assert_equal [ "finish 3/3 failed=0 ana", "success 3/3 failed=0 ana" ], Event.names.last(2).sort
    assert batch.reload.succeeded?
  end

  test "accepts classes and bulk enqueueing" do
    batch = Batch.enqueue(on_finish: RetriedJob) { ActiveJob.perform_all_later(Array.new(5) { RecordJob.new("job") }) }
    assert_equal 5, batch.total_jobs
    drain
    assert_equal [ "job" ] * 5 + [ "done" ], Event.names
  end

  test "on_failure doesn't wait for the rest of the jobs" do
    batch = Batch.enqueue(**callbacks) { [ FailingJob, FailingJob, WaitingJob ].each(&:perform_later) }
    with_worker do
      wait_until { Event.exists? && Job.failed.count == 2 }
      assert_match(/\Afailure/, Event.names.sole)
      assert_not batch.reload.finished?
      WaitingJob.gate << true
      wait_until { Event.count == 2 }
    end
    assert_equal "finish 1/3 failed=2", Event.names.last
    assert batch.reload.failed?
    assert_not batch.succeeded?
  end

  test "an empty batch finishes right away" do
    batch = Batch.enqueue(**callbacks)
    assert batch.succeeded?
    drain
    assert_equal [ "finish 0/0 failed=0", "success 0/0 failed=0" ], Event.names.sort
  end

  test "commits or rolls back with the caller's transaction" do
    ActiveRecord::Base.transaction do
      Batch.enqueue(**callbacks) { RecordJob.perform_later("a") }
      raise ActiveRecord::Rollback
    end
    assert_raises(RuntimeError) { Batch.enqueue { RecordJob.perform_later("a"); raise "boom" } }
    assert_equal [ 0, 0 ], [ Batch.count, Job.count ]
    assert_nil Batch.open
  end

  test "jobs enqueued outside the block or by another job don't join" do
    Batch.enqueue { RecordJob.perform_later("in") }
    RecordJob.perform_later("out")
    assert_equal [ true, false ], Job.order(:id).map { |job| job.batch_id.present? }
  end

  test "a nested batch doesn't take the jobs of the outer one" do
    inner = nil
    outer = Batch.enqueue do
      RecordJob.perform_later("outer")
      inner = Batch.enqueue { RecordJob.perform_later("inner") }
      RecordJob.perform_later("outer")
    end
    assert_equal [ 2, 1 ], [ outer.total_jobs, inner.total_jobs ]
  end

  test "jobs can add jobs to their batch" do
    Batch.enqueue(on_finish: CallbackJob.new("finish")) { AddingJob.perform_later(4) }
    drain(threads: 5)
    assert_equal [ "job" ] * 31 + [ "finish 31/31 failed=0" ], Event.names
  end

  test "a finished batch doesn't accept jobs, and doesn't leave them enqueued" do
    batch = Batch.enqueue
    ActiveRecord::Base.transaction do
      assert_raises(Batch::AlreadyFinished) { batch.add { RecordJob.perform_later("a") } }
    end
    assert_equal 0, Job.count
  end

  test "a job that's retried stays in its batch and counts once" do
    Batch.enqueue(on_success: CallbackJob.new("success")) { RetriedJob.perform_later }
    drain
    assert_equal [ "done", "success 1/1 failed=0" ], Event.names
  end

  test "retrying the failed jobs reopens the batch" do
    [ ->(batch) { batch.retry! }, ->(_) { Job.failed.sole.retry! } ].each do |retry_failed|
      batch = Batch.enqueue(**callbacks) { FailingJob.perform_later }
      FailingJob.broken = true
      with_worker { wait_until { Event.count == 2 } }
      assert batch.reload.failed?

      FailingJob.broken = false
      retry_failed.(batch)
      assert_not batch.reload.finished?
      drain
      assert batch.reload.succeeded?
      assert_equal [ "failure 0/1 failed=1", "finish 0/1 failed=1", "finish 1/1 failed=0", "success 1/1 failed=0" ], Event.names.sort
      Event.delete_all
    end
  end

  test "each batch enqueues its callbacks once when its last jobs finish at the same time" do
    batches = Integer(ENV.fetch("STRESS", 100))
    batches.times { |i| Batch.enqueue(on_finish: RecordJob.new(i.to_s)) { ActiveJob.perform_all_later(Array.new(4) { RecordJob.new("job") }) } }
    with_worker(threads: 4, heartbeat_interval: 30) do
      with_worker(threads: 4, heartbeat_interval: 30) { wait_until(60) { Job.none? && Batch.unfinished.none? } }
    end
    assert_equal batches.times.map(&:to_s).sort, (Event.names - [ "job" ]).sort
    assert_equal batches * 5, Event.count
  end

  test "every batch finishes once although its workers are killed" do
    batches = Integer(ENV.fetch("STRESS", 100))
    batches.times { |i| Batch.enqueue(on_finish: RepeatableJob.new(i.to_s)) { ActiveJob.perform_all_later(Array.new(4) { RepeatableJob.new("job") }) } }
    ActiveRecord::Base.connection_handler.clear_all_connections!
    start = -> { fork { $stderr.reopen(File::NULL); SteamQueue::Worker.new(threads: 4, polling_interval: 0.02, heartbeat_interval: 0.2, alive_threshold: 1).run } }
    pids = Array.new(3) { start.() }
    10.times do
      sleep 0.1 + rand / 5
      pid = pids.shift
      ::Process.kill(:KILL, pid)
      ::Process.wait(pid)
      pids << start.()
    end
    wait_until(60) { Job.none? && Batch.unfinished.none? }

    finished = Event.names - [ "job" ]
    assert_equal batches.times.map(&:to_s).sort, finished.uniq.sort
    # A callback is enqueued once, but runs again if its worker dies while running it
    assert_operator finished.size, :<=, batches + 10 * 4
    assert_equal batches, Batch.finished.count
  ensure
    pids&.each { |pid| ::Process.kill(:KILL, pid); ::Process.wait(pid) }
  end

  test "works with concurrency limits" do
    Batch.enqueue(on_success: CallbackJob.new("success")) { 5.times { LimitedJob.perform_later("a") } }
    drain
    assert_equal "success 5/5 failed=0", Event.names.last
    assert_equal 6, Event.count
  end

  test "the sweep settles batches that nobody settled" do
    batch = Batch.enqueue(**callbacks) { RecordJob.perform_later("a") }
    Job.sole.destroy!
    Batch.sweep
    assert batch.reload.finished?
    assert_equal 2, Job.count

    Batch.sweep
    assert_equal 2, Job.count
  end

  test "a batch locked by someone that's adding jobs is left for later" do
    batch = Batch.enqueue { RecordJob.perform_later("a") }
    Job.delete_all
    Thread.new do
      Batch.transaction do
        batch.add { RecordJob.perform_later("b") }
        assert_equal [ batch.id ], Thread.new { Batch.settle([ batch.id ]) }.value
      end
    end.join
    assert_empty Batch.settle([ batch.id ])
    assert_not batch.reload.finished?
  end

  class BrokenKeyJob < ApplicationJob
    cattr_accessor :broken
    limits_concurrency key: -> { broken ? raise(ArgumentError, "no key") : "a" }
    def perform = Event.create!(name: "fixed")
  end

  test "a callback that can't be enqueued is kept as a failed job, and the others are enqueued" do
    BrokenKeyJob.broken = false
    failures = []
    original, SteamQueue.on_failure = SteamQueue.on_failure, ->(error, job) { failures << [ error.class, job.job_class ] }
    batch = Batch.enqueue(on_success: BrokenKeyJob.new, on_finish: RecordJob.new("finish")) { RecordJob.perform_later("a") }
    BrokenKeyJob.broken = true
    missing = Batch.enqueue(on_success: RecordJob.new("success"), on_finish: RecordJob) { RecordJob.perform_later("b") }
    missing.update_columns(on_finish: missing.on_finish.merge("job_class" => "MissingJob"))
    drain
    assert batch.reload.finished? && missing.reload.finished?
    assert_equal %w[ a b finish success ], Event.names.sort
    assert_equal [ [ ArgumentError, "BatchTest::BrokenKeyJob" ], [ ActiveJob::UnknownJobClassError, "MissingJob" ] ], failures.sort_by(&:last)

    failed = Job.failed.find_by(batch_id: batch.id)
    assert_raises(ArgumentError) { failed.retry! }
    BrokenKeyJob.broken = false
    failed.reload.retry!
    assert_equal [ "arriving", "BatchTest::BrokenKeyJob/a" ], Job.where(id: failed.id).pick(:state, :key)
    drain
    assert_equal "fixed", Event.names.last
  ensure
    SteamQueue.on_failure = original
  end

  test "a callback that can't be enqueued because of the database is left for later" do
    batch = Batch.enqueue(on_finish: RecordJob.new("finish")) { RecordJob.perform_later("a") }
    Job.delete_all
    stub(Job, :enqueue_now, ->(*, **) { raise ActiveRecord::Deadlocked }) { Batch.sweep }
    assert_not batch.reload.finished?
    Batch.sweep
    assert batch.reload.finished?
    assert_equal 1, Job.ready.count
  end

  test "old batches are deleted unless they have jobs" do
    old, failed, recent = Array.new(3) { Batch.enqueue }
    Batch.where(id: [ old.id, failed.id ]).update_all(finished_at: 2.days.ago)
    Batch.with_open(Batch::Open.new(failed.id)) { RecordJob.perform_later("a") }
    Batch.sweep
    assert_equal [ failed.id, recent.id ], Batch.order(:id).ids
  end

  test "jobs that are enqueued after the commit can't join" do
    assert_raises(ArgumentError) { Batch.enqueue { DeferredJob.perform_later } }
    assert_raises(ArgumentError) { Batch.enqueue { ActiveJob.perform_all_later(DeferredJob.new) } }
    DeferredJob.perform_later
    assert_equal 1, Job.count
  end

  class BrokenRecord < ActiveRecord::Base
    include GlobalID::Identification
    self.table_name = "events"
    def self.find(id) = where("missing_column = 1").load
  end

  test "a batch finishes even if the arguments of its callback can't be loaded because of SQL" do
    record = BrokenRecord.create!(name: "a")
    stub(GlobalID, :app, -> { "test" }) do
      batch = Batch.enqueue(on_finish: RecordJob.new(record)) { RecordJob.perform_later("a") }
      drain
      assert batch.reload.finished?
      assert_match(/DeserializationError/, Job.sole.error)
    end
  end

  test "a batch whose failed jobs are retried at once isn't failed anymore" do
    batch = Batch.create!(metadata: {}, total_jobs: 2, failed_at: Time.current, finished_at: Time.current)
    jobs = Array.new(2) { Job.create!(active_job_id: "x", queue: "q", state: :failed, payload: {}, batch_id: batch.id) }
    other = nil
    Job.transaction do
      jobs.first.retry!
      other = Thread.new { Job.find(jobs.last.id).retry! }
      sleep 0.2
    end
    other.join
    assert_nil batch.reload.failed_at
  end
end
