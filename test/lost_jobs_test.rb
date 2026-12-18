require "test_helper"
require "async"

# Ways to lose a job, or to stop the others from running
class LostJobsTest < SteamQueue::TestCase
  Record = SteamQueue::Recurring::Record
  ProcessRecord = SteamQueue::ProcessRecord

  class OddError < StandardError
    cattr_accessor :text
    def message = text == :raise ? raise("no message") : text
  end

  class HookJob < LimitedJob
    def perform(_) = LimitedJob.hook
  end

  class OddErrorJob < ApplicationJob
    def perform = raise(OddError)
  end

  class KillerJob < ApplicationJob
    def perform = Thread.exit
  end

  class LeakyJob < ApplicationJob
    def perform(how)
      connection = ActiveRecord::Base.lease_connection
      case how
      when "open" then connection.execute("BEGIN")
      when "aborted" then connection.execute("BEGIN; SELECT 1 / 0")
      when "active_record" then connection.begin_transaction
      end
    ensure
      ActiveRecord::Base.connection_pool.release_connection unless how == "active_record"
    end
  end

  class DeferredJob < ApplicationJob
    self.enqueue_after_transaction_commit = true
    def perform = Event.create!(name: "deferred")
  end

  class UniqueJob < ApplicationJob
    before_enqueue { throw :abort if SteamQueue::Job.any? }
  end

  class UniqueRetryJob < UniqueJob
    retry_on StandardError, wait: 0
    def perform = raise("boom")
  end

  class UniqueRescueJob < UniqueJob
    rescue_from(StandardError) { retry_job }
    def perform = raise("boom")
  end

  class UniqueBlockJob < UniqueJob
    retry_on(StandardError, attempts: 1) { |job, _| job.retry_job }
    def perform = raise("boom")
  end

  class BinaryJob < ApplicationJob
    retry_on RuntimeError, wait: 0

    def perform(text)
      text.force_encoding("BINARY")
      raise "boom"
    end
  end

  class LongQueueJob < ApplicationJob
    retry_on RuntimeError, wait: 0, queue: "q" * 300
    def perform = raise("boom")
  end

  class CutOffJob < ApplicationJob
    around_perform { |_, block| Timeout.timeout(0.2, &block) }
    retry_on Timeout::Error, wait: 0, attempts: 2

    def perform = executions == 1 ? Event.where("pg_sleep(2) IS NULL").load : Event.create!(name: "retried")
  end

  class SecretJob < ApplicationJob
    self.log_arguments = false
    def perform(secret) = Event.create!(name: secret.inspect)
  end

  def register = ProcessRecord.register(SecureRandom.uuid)

  def die(process_id) = ProcessRecord.where(id: process_id).update_all("last_heartbeat_at = now() - interval '1 hour'")

  test "a job that could never be admitted is rejected when it's enqueued" do
    assert_raises(ActiveRecord::ValueTooLong) { LimitedJob.perform_later(SecureRandom.alphanumeric(5000)) }
    assert_raises(ActiveRecord::ValueTooLong) { RecordJob.set(queue: "q" * 5000, wait: 1.hour).perform_later("a") }
    LimitedJob.perform_later("é" * 500)
    drain
    assert_equal 1, Event.count
  end

  test "claims jobs even if admitting others fails" do
    SteamQueue::Functions.ensure!
    Job.with_connection { |c| c.execute("ALTER FUNCTION steam_queue_admit RENAME TO steam_queue_admit_gone") }
    RecordJob.perform_later("a")
    stub(SteamQueue::Functions, :ensure!, -> { }) { with_worker { wait_until { Event.any? } } }
  ensure
    Job.with_connection { |c| c.execute("ALTER FUNCTION steam_queue_admit_gone RENAME TO steam_queue_admit") }
  end

  test "null bytes in arguments that aren't recorded" do
    SecretJob.perform_later("a\0b")
    drain
    assert_equal [ '"a\u0000b"' ], Event.names

    SecretJob.perform_later("a\0b")
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    ProcessRecord.release(process_id, crashed: true)
    assert_equal %w[ ready ], states
    assert_not SteamQueue::ExecutionRecord.last.payload.key?("arguments")
  end

  [ nil, :symbol, { a: 1 }, :raise ].each do |text|
    test "a job whose error has #{text.inspect} as its message fails" do
      OddError.text = text
      OddErrorJob.perform_later
      with_worker(heartbeat_interval: 0.1) { wait_until(3) { Job.failed.any? } }
      assert_match(/OddError/, Job.sole.error)
    end
  end

  test "a job that kills its thread fails, and the thread is replaced" do
    2.times { KillerJob.perform_later }
    RecordJob.perform_later("a")
    with_worker(threads: 1, heartbeat_interval: 0.1) { wait_until(5) { Event.any? && Job.running.none? } }
    assert_equal %w[ failed failed ], states
    assert_match(/thread/, Job.first.error)
  end

  test "a job whose thread dies while it's finishing it isn't repeated" do
    RecordJob.perform_later("a")
    killed = false
    finish = Job.method(:finish)
    stub(Job, :finish, ->(*args, **options) { killed ? finish.call(*args, **options) : (killed = true) && Thread.exit }) do
      with_worker(heartbeat_interval: 0.1) { wait_until { killed } and sleep 0.5 }
    end
    assert_equal [ "a" ], Event.names
    drain
    assert_equal [ "a" ], Event.names
    assert_match(/WorkerStopped/, Job.sole.error)
  end

  { UniqueRetryJob => /boom/, UniqueRescueJob => /retry of the job was aborted/, UniqueBlockJob => /boom/ }.each do |job_class, error|
    test "#{job_class.name.demodulize}, whose callback aborts its retry, fails" do
      job_class.perform_later
      drain
      assert_match error, Job.failed.sole.error
    end
  end

  test "a worker whose reactor was killed stops, and counts it as a crash" do
    KillerJob.perform_later
    worker = SteamQueue::Worker.new(fibers: 2, polling_interval: 0.02, heartbeat_interval: 0.1)
    crashed = nil
    release = ProcessRecord.method(:release)
    stub(ProcessRecord, :release, ->(id, **options) { crashed = options[:crashed]; release.(id, **options) }) do
      assert_raises(SteamQueue::Pool::Died) { Timeout.timeout(5) { worker.run } }
    end
    assert crashed
    assert_includes [ [ "ready", 4 ], [ "failed", nil ] ], Job.pick(:state, :interruption)
    assert_equal 0, ProcessRecord.count
  end

  %w[ open aborted active_record ].each do |how|
    test "a job that leaves a transaction #{how} doesn't affect the others" do
      LeakyJob.perform_later(how)
      with_worker(threads: 1, heartbeat_interval: 0.2) do
        wait_until(5) { Job.where(state: [ :ready, :running ]).none? }
        5.times { |i| RecordJob.perform_later(i.to_s) }
        LimitedJob.perform_later("limited")
        RecordJob.set(wait: 0.1).perform_later("scheduled")
        wait_until(5) { Event.count == 7 }
        wait_until(5) { Job.where.not(state: :failed).none? }
      end
      # Seen from another connection, so it's committed
      assert_equal (0...5).map(&:to_s) + %w[ limited scheduled ], Event.names.sort
      assert_equal %w[ failed ], states
    end
  end

  test "a job left locked by its dead worker doesn't hold back its other jobs" do
    3.times { |i| RepeatableJob.perform_later(i.to_s) }
    process_id = register
    Job.claim(process_id, [ "*" ], 3)
    die(process_id)

    locked, unlock = Thread::Queue.new, Thread::Queue.new
    transaction = Thread.new { Job.transaction { Job.lock.find(1); locked << true; unlock.pop } }
    locked.pop
    with_worker(heartbeat_interval: 0.1, alive_threshold: 30) do
      wait_until(5) { Event.count == 2 }
      unlock << true
      wait_until(5) { Event.count == 3 }
    end
    assert_equal 0, ProcessRecord.count
  ensure
    unlock << true
    transaction.join
  end

  test "a job whose worker died fails instead of running again, and gives its slot" do
    2.times { LimitedJob.perform_later("a") }
    Job.admit(10)
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    die(process_id)
    with_worker(heartbeat_interval: 0.1, alive_threshold: 30) { wait_until(5) { Event.any? && Job.running.none? } }

    assert_equal 1, Event.count
    assert_equal [ "failed", "SteamQueue::WorkerDied: The worker died while running this job\n" ], Job.pick(:state, :error)
    Job.sole.retry!
    drain
    assert_equal 2, Event.count
  end

  test "a worker given up for dead can still finish its job, without giving its slot twice" do
    3.times { LimitedJob.perform_later("a") }
    Job.admit(10)
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    ProcessRecord.release(process_id, crashed: true)
    assert_equal %w[ ready blocked blocked ], states
    assert Job.finish(1, process_id)
    assert_equal %w[ ready blocked ], states
    assert_equal %w[ crashed succeeded ], SteamQueue::ExecutionRecord.order(:id).pluck(:outcome)
  end

  test "a retry isn't enqueued if the worker dies before finishing the job" do
    RepeatableJob.perform_later("a")
    3.times do |i|
      process_id = register
      id, payload, _, interruption = Job.claim(process_id, [ "*" ], 1).sole
      # Handles the interruption, and dies
      SteamQueue::Execution.new(id, payload, interruption).perform if i == 1
      ProcessRecord.release(process_id, crashed: true) if i < 2
      Job.finish(id, process_id) if i == 2
    end
    assert_empty Job.all
  end

  test "a worker given up for dead can't retry a job that was already retried" do
    RepeatableJob.perform_later("a")
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    ProcessRecord.release(process_id, crashed: true)
    drain
    assert_nil Job.finish(1, process_id, :retried, nil, retry_row: { active_job_id: "x", queue: "default", state: :ready, payload: {} })
    assert_empty Job.all
    assert_equal [ "a" ], Event.names
  end

  test "a job whose retry can't be enqueued fails" do
    LongQueueJob.perform_later
    BinaryJob.perform_later("café")
    drain
    assert_equal %w[ ActiveRecord::ValueTooLong JSON::GeneratorError ], Job.failed.order(:id).pluck(:error).map { |error| error[/\A[\w:]+(?=: )/] }
  end

  test "a query that's cut off by a timeout isn't a transaction left open" do
    Event.create!(name: "a")
    CutOffJob.perform_later
    drain
    assert_equal %w[ a retried ], Event.names
  end

  test "a job retried while its failure is being reported runs once, and keeps its slot" do
    attempts = Thread::Queue.new
    running = Thread::Queue.new
    stub(LimitedJob, :hook, -> { attempts << true; attempts.size == 1 ? raise("boom") : (running << true; sleep 1) }) do
      stub(SteamQueue, :failed, ->(id, _) { Job.find(id).retry!; running.pop }) do
        HookJob.perform_later("a")
        with_worker(heartbeat_interval: 0.1) { wait_until { Job.none? } }
      end
    end
    assert_equal 2, attempts.size
  end

  test "a failure whose response was lost doesn't end the next execution of the job" do
    attempts = Thread::Queue.new
    finish, lost = Job.method(:finish), false
    lose = ->(*args, **options) do
      result = finish.call(*args, **options)
      next result if lost

      lost = true
      Job.sole.retry!
      wait_until { attempts.size == 2 }
      raise ActiveRecord::ConnectionFailed
    end
    stub(LimitedJob, :hook, -> { attempts << true; attempts.size == 1 ? raise("boom") : sleep(0.5) }) do
      stub(Job, :finish, lose) do
        HookJob.perform_later("a")
        with_worker { wait_until { Job.none? } }
      end
    end
    assert_empty Job.all
    assert_equal 2, attempts.size
  end

  test "once it's retried, the worker given up for dead can't finish it" do
    RecordJob.perform_later("a")
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    ProcessRecord.release(process_id, crashed: true)
    drain
    assert Job.sole.failed?
    Job.sole.retry!
    assert_nil Job.finish(1, process_id)
    assert_equal %w[ ready ], states
  end

  test "a worker that was given up for dead can't claim more, even if a job is still locked" do
    2.times { |i| RecordJob.perform_later(i.to_s) }
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    Job.transaction do
      Job.lock.find(1)
      Thread.new { ProcessRecord.release(process_id, crashed: true) }.join
    end
    assert_not ProcessRecord.heartbeat(process_id)
    assert_empty Job.claim(process_id, [ "*" ], 5)
  end

  test "jobs of a process that no longer exists are released" do
    RecordJob.perform_later("a")
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    ProcessRecord.delete_all
    with_worker(heartbeat_interval: 0.1) { wait_until(5) { Job.failed.any? } }
  end

  test "dead workers' jobs are recovered even if other maintenance fails" do
    RecordJob.perform_later("a")
    process_id = register
    Job.claim(process_id, [ "*" ], 1)
    die(process_id)
    stub(SteamQueue::ExecutionRecord, :clear, ->(_) { raise "broken" }) do
      with_worker(heartbeat_interval: 0.1) { wait_until(5) { Job.failed.any? } }
    end
  end

  test "a worker doesn't judge the others when the database's clock changes" do
    other = register
    worker = SteamQueue::Worker.new(heartbeat_interval: 0.5, alive_threshold: 2, polling_interval: 0.02)
    thread = Thread.new { worker.run }
    wait_until { ProcessRecord.count == 2 }
    ProcessRecord.update_all("last_heartbeat_at = last_heartbeat_at - interval '1 hour'")
    wait_until { ProcessRecord.where.not(id: other).where("last_heartbeat_at > now() - interval '1 minute'").any? }
    sleep 0.2
    assert ProcessRecord.exists?(other)
    # The other one sends none
    wait_until { !ProcessRecord.exists?(other) }
  ensure
    worker.stop
    thread.join
  end

  test "idle workers look after the others whatever their polling interval" do
    process_id = register
    die(process_id)
    worker = SteamQueue::Worker.new(heartbeat_interval: 0.3, alive_threshold: 1, polling_interval: 60)
    thread = Thread.new { worker.run }
    wait_until(5) { !ProcessRecord.exists?(process_id) }
  ensure
    worker.stop
    thread.join
  end

  test "a job whose end was lost isn't run again" do
    RecordJob.perform_later("a")
    row = Job.sole.attributes
    with_worker(heartbeat_interval: 0.3, alive_threshold: 2) do |worker|
      wait_until { Event.any? && Job.none? }
      Job.insert!(row.merge("state" => "running", "process_id" => worker.process_id, "started_at" => Time.current))
      wait_until(5) { Job.failed.any? }
    end
    assert_equal 1, Event.count
    assert_match(/WorkerDied/, Job.sole.error)
  end

  class ReadingJob < ApplicationJob
    retry_on(RuntimeError, wait: 0) { }

    def perform
      ActiveRecord::Base.connecting_to(role: ActiveRecord.reading_role, prevent_writes: true)
      raise "boom"
    end
  end

  test "a job can't leave its thread in another role" do
    ReadingJob.perform_later
    RecordJob.perform_later("a")
    with_worker(threads: 1) { wait_until { Job.none? } }
    assert_equal 1, Event.count
  end

  test "a worker that missed its own heartbeats doesn't judge the others" do
    RecordJob.perform_later("a")
    other = register
    Job.claim(other, [ "*" ], 1)
    worker = SteamQueue::Worker.new(heartbeat_interval: 0.3, alive_threshold: 1, polling_interval: 0.02)
    down, back_at = false, 0
    heartbeat = ProcessRecord.method(:heartbeat).to_proc
    stub(ProcessRecord, :heartbeat, ->(id) { down ? raise(ActiveRecord::ConnectionFailed, "down") : heartbeat.call(id).tap { back_at ||= Time.now.to_f + 0.1 } }) do
      thread = Thread.new { worker.run }
      other_thread = Thread.new { loop { heartbeat.call(other) if back_at && Time.now.to_f > back_at; sleep 0.02 } }
      sleep 0.5
      # The other one comes back a bit after this one
      down, back_at = true, nil
      sleep 1.5
      down = false
      sleep 1
      assert_equal [ [ "running", other, nil ] ], Job.pluck(:state, :process_id, :interruption)
    ensure
      other_thread.kill
      worker.stop
      thread.join
    end
  end

  test "a query that was slow once doesn't put off the next ones for long" do
    worker = SteamQueue::Worker.new
    times = [ 0, 1000 ]
    stub(worker, :now, -> { times.shift || 1000 }) do
      again = nil
      worker.send(:backing_off, ->(at) { again = at }) { }
      assert_includes 1001..1010, again
    end
  end

  test "a recurring run isn't lost if its job waits for commits" do
    task = SteamQueue::Recurring.new("task" => { "class" => "LostJobsTest::DeferredJob", "schedule" => "every hour" })
    task.sync
    Record.update_all("next_run_at = now() - interval '1 minute'")
    stub(Job, :insert_all!, ->(*, **) { raise ActiveRecord::ConnectionFailed, "down" }) { task.enqueue_due }
    assert_operator Record.first.next_run_at, :<, Time.now
    task.enqueue_due
    assert_equal 1, Job.count
  end

  test "a worker with the old schedule doesn't overwrite the new one" do
    old, new = [ "0 3 1 * *", "every minute" ].map { |schedule| SteamQueue::Recurring.new("task" => { "class" => "RecordJob", "args" => "a", "schedule" => schedule }) }
    old.sync
    new.sync
    Record.update_all("next_run_at = now() - interval '1 minute'")
    old.enqueue_due
    assert_equal "every minute", Record.first.schedule
    new.enqueue_due
    assert_equal 1, Job.count
  end

  test "changing the schedule doesn't lose a run that was due" do
    SteamQueue::Recurring.new("task" => { "class" => "RecordJob", "args" => "a", "schedule" => "every hour" }).sync
    Record.update_all("next_run_at = now() - interval '1 minute'")
    SteamQueue::Recurring.new("task" => { "class" => "RecordJob", "args" => "a", "schedule" => "every day at 3am" }).sync
    assert_equal 1, Job.count
    assert_operator Record.first.next_run_at, :>, Time.now
  end

  test "a blocked job whose priority is raised gets the next slot" do
    3.times { LimitedJob.perform_later("a") }
    Job.admit(10)
    Job.find(3).update!(priority: -10)
    process_id = register
    Job.finish(Job.claim(process_id, [ "*" ], 5).sole.first, process_id)
    assert_equal({ 2 => "blocked", 3 => "ready" }, Job.pluck(:id, :state).to_h)
  end

  test "the worker keeps its heartbeats when its jobs use up the connections" do
    worker = SteamQueue::Worker.new(fibers: 60, polling_interval: 0.02, heartbeat_interval: 0.2, alive_threshold: 1)
    60.times { SlowQueryJob.perform_later }
    thread = Thread.new { worker.run }
    wait_until { Job.running.any? }
    late = 0
    15.times do
      sleep 0.2
      late = [ late, Job.with_connection { |c| c.select_value("SELECT coalesce(max(extract(epoch FROM clock_timestamp() - last_heartbeat_at)), 9) FROM steam_queue_processes") }.to_f ].max
    end
    assert_operator late, :<, 0.8
  ensure
    worker.stop
    thread.join
  end

  class SlowQueryJob < ApplicationJob
    def perform = 4.times { ActiveRecord::Base.with_connection { |connection| connection.execute("SELECT pg_sleep(0.3)") } }
  end

  test "a transaction isn't forgotten if the connection drops again while it connects" do
    connection = Event.lease_connection
    connection.disconnect!
    drops = 1
    connection.define_singleton_method(:configure_connection) do
      raise ActiveRecord::ConnectionFailed if (drops -= 1) >= 0
      super()
    end
    Event.transaction do
      RecordJob.perform_later("a")
      raise ActiveRecord::Rollback
    end
    assert_operator drops, :<, 0
    assert_equal 0, Job.count
  ensure
    connection.singleton_class.remove_method(:configure_connection)
    ActiveRecord::Base.release_connection
  end

  test "a transaction isn't forgotten if the connection drops again while it begins" do
    connection = Event.lease_connection
    Event.transaction do
      connection.materialize_transactions
      drops = 1
      connection.define_singleton_method(:begin_db_transaction) do
        raise ActiveRecord::ConnectionFailed if (drops -= 1) >= 0
        super()
      end
      connection.reconnect!(restore_transactions: true)
      assert_equal(-1, drops)
      RecordJob.perform_later("a")
      raise ActiveRecord::Rollback
    end
    assert_equal 0, Job.count
  ensure
    connection.singleton_class.remove_method(:begin_db_transaction)
    ActiveRecord::Base.release_connection
  end

  test "a transaction whose connection was lost isn't taken for committed" do
    assert_raises(ActiveRecord::ConnectionFailed, ActiveRecord::ConnectionNotEstablished) do
      Event.transaction do
        RecordJob.perform_later("a")
        Event.with_connection { |connection| connection.select_value("SELECT pg_terminate_backend(pg_backend_pid())") } rescue nil
      end
    end
    assert_equal 0, Job.count
    Event.transaction { RecordJob.perform_later("b") }
    assert_equal 1, Job.count
  end

  test "the app can end a transaction with SQL, as some migrations do" do
    Event.transaction do
      Event.create!(name: "a")
      Event.with_connection { |connection| connection.execute("COMMIT") }
    end
    assert_equal 1, Event.count
  end

  class SettingJob < ApplicationJob
    def perform(sql) = ActiveRecord::Base.with_connection { |connection| connection.execute(sql) }
  end

  test "a worker gets over the settings that a job leaves in its connection" do
    [ "SET default_transaction_read_only = on", "SET search_path TO reports" ].each { |sql| SettingJob.perform_later(sql) }
    2.times { RecordJob.perform_later("a") }
    drain(threads: 1)
    assert_equal %w[ succeeded ] * 4, SteamQueue::ExecutionRecord.pluck(:outcome)
  end

  test "a worker gets over its own connection being read-only" do
    broken = false
    break_connection = ->(_) { broken ||= ActiveRecord::Base.lease_connection.execute("SET default_transaction_read_only = on") }
    stub(SteamQueue::ExecutionRecord, :clear, break_connection) do
      with_worker(heartbeat_interval: 0.1) do
        wait_until { broken }
        RecordJob.perform_later("a")
        wait_until { Event.any? }
      end
    end
  end

  class AbstractJob < ApplicationJob
    before_enqueue { raise NotImplementedError }
    def perform = nil
  end

  test "a job that can't be enqueued because of a mistake in its code doesn't stop the worker" do
    RecordJob.perform_later("a")
    with_worker(heartbeat_interval: 0.1, recurring: { task: { class: "LostJobsTest::AbstractJob", schedule: "every hour" } }) do
      wait_until { Record.any? }
      Record.update_all("next_run_at = now()")
      sleep 1.2
      RecordJob.perform_later("b")
      wait_until { Event.count == 2 }
    end
  end

  class ForkJob < ApplicationJob
    def perform
      pid = fork or return
      Process.wait(pid)
      sleep 0.2
      Event.create!(name: "parent")
    end
  end

  test "the child of a job that forks doesn't finish the job" do
    ForkJob.perform_later
    ActiveRecord::Base.connection_handler.clear_all_connections!
    worker = fork { SteamQueue::Worker.new.run }
    wait_until { SteamQueue::ExecutionRecord.any? }
    assert_equal %w[ parent ], Event.names
    assert_equal %w[ succeeded ], SteamQueue::ExecutionRecord.pluck(:outcome)
  ensure
    Process.kill(:KILL, worker) && Process.wait(worker)
  end

  class UndoneRetryJob < ApplicationJob
    def perform(nested, again)
      Event.create!(name: "attempt #{executions}")
      return if executions > 1

      Event.transaction do
        Event.transaction(requires_new: nested) do
          retry_job
          raise ActiveRecord::Rollback if nested
        end
        raise ActiveRecord::Rollback unless nested
      end
      retry_job if again
    end
  end

  test "a job that's retried in a transaction is retried once, even if it's rolled back or the job is retried again" do
    [ true, false ].product([ true, false ]).each do |nested, again|
      UndoneRetryJob.perform_later(nested, again)
      drain
      assert_equal 0, Job.count
      assert_equal [ "attempt 1", "attempt 2" ], Event.names
      Event.delete_all
    end
  end

  class DeferredRetryJob < ApplicationJob
    self.enqueue_after_transaction_commit = true

    def perform(rollback)
      return Event.create!(name: "retried") if executions > 1

      Event.transaction do
        retry_job(wait: 0)
        raise ActiveRecord::Rollback if rollback
      end
    end
  end

  test "a job whose retry waits for a commit fails if it's rolled back" do
    [ true, false ].each { |rollback| DeferredRetryJob.perform_later(rollback) }
    drain
    assert_match(/EnqueueError/, Job.sole.error)
    assert_equal %w[ retried ], Event.names
  end

  class RetryElsewhereJob < ApplicationJob
    cattr_accessor :threads, :gate

    def perform(how)
      Event.create!(name: "#{how} #{executions}")
      return if executions > 1

      case how
      when "fiber" then Async { retry_job(wait: 0) }.wait
      when "thread" then Thread.new { retry_job(wait: 0) }.join
      when "bulk" then ActiveJob.perform_all_later(self, RecordJob.new("other"))
      when "late" then threads << Thread.new { gate.pop; retry_job(wait: 0) }
      end
      raise Exception, "failed" if how == "bulk"
    end
  end

  test "a job that retries itself in another fiber or thread, or with others, is retried when it ends" do
    %w[ fiber thread ].each { |how| RetryElsewhereJob.perform_later(how) }
    stub(Job, :insert_all!, ->(*, **) { flunk "It was enqueued before the job ended" }) { drain(fibers: 2) }
    assert_equal [ "fiber 1", "fiber 2", "thread 1", "thread 2" ], Event.names.sort
    Event.delete_all

    RetryElsewhereJob.perform_later("bulk")
    drain
    assert_equal [ "bulk 1", "other" ], Event.names
    assert_equal %w[ failed ], states
  end

  class CopiesJob < ApplicationJob
    def perform(how, name = nil)
      return Event.create!(name: name) if name

      %w[ a b ].each do |name|
        copy = how == "dup" ? dup : self.class.deserialize(serialize)
        copy.job_id = SecureRandom.uuid
        copy.arguments = [ how, name ]
        copy.send(:instance_variable_set, :@serialized_arguments, nil)
        copy.enqueue
      end
    end
  end

  class ClosesConnectionJob < ApplicationJob
    def perform = Event.with_connection { |connection| connection.raw_connection.close }
  end

  test "a job that closes its connection doesn't affect the others" do
    errors = []
    stub(SteamQueue, :report, ->(error) { errors << error }) do
      ClosesConnectionJob.perform_later
      5.times { |i| RecordJob.perform_later(i.to_s) }
      drain(threads: 1)
    end
    assert_empty errors
    assert_equal 5, Event.count
    assert_equal 0, Job.count
  end

  class StopsReactorJob < ApplicationJob
    def perform = Async::Task.new { raise NotImplementedError }.run
  end

  test "the jobs of a worker whose reactor stopped are released at once" do
    [ SleepingJob, StopsReactorJob ].each(&:perform_later)
    worker = SteamQueue::Worker.new(fibers: 2, polling_interval: 0.02)
    assert_raises(SteamQueue::Pool::Died) { Timeout.timeout(5) { worker.run } }
    assert_equal 0, Job.running.count
    assert_equal 0, ProcessRecord.count
  end

  test "a job can enqueue copies of itself with another id" do
    %w[ dup deserialize ].each { |how| CopiesJob.perform_later(how) }
    drain
    assert_equal %w[ a a b b ], Event.names.sort
  end

  class MovedJob < ApplicationJob
    def perform = retry_job
  end

  test "a job left here by an app that moves its class to another queue is retried in the new one" do
    MovedJob.perform_later
    MovedJob.queue_adapter = :test
    drain
    assert_equal 0, Job.count
    assert_equal 1, MovedJob.queue_adapter.enqueued_jobs.size
  ensure
    MovedJob.queue_adapter = :steam_queue
  end

  class ChildErrorJob < ApplicationJob
    def perform(how)
      case how
      when "child" then Async { raise NotImplementedError, "in a child task" }.wait
      when "grandchild" then Async { Async { raise NotImplementedError, "in a child task" }.wait }.wait
      when "exit" then Async { exit }.wait
      when "schedule" then Fiber.schedule { raise NotImplementedError }
      when "reactor" then Fiber.scheduler.async { raise NotImplementedError, "in a child task" }.wait
      when "reactor stop" then Fiber.scheduler.async { sleep }.tap(&:stop).wait
      when "stop" then Async { sleep }.tap(&:stop).wait
      end
    end
  end

  class SleepingJob < ApplicationJob
    def perform = (sleep 0.3; Event.create!(name: "slept"))
  end

  test "any error in a child task of a job fails only that job" do
    2.times { SleepingJob.perform_later }
    [ "child", "grandchild", "exit", "reactor", "stop", "reactor stop", "schedule" ].each { |how| ChildErrorJob.perform_later(how) }
    drain(fibers: 9)
    assert_equal %w[ slept slept ], Event.names
    assert_equal 4, Job.count
    child, grandchild, exited, reactor = Job.order(:id).pluck(:error)
    assert_match(/NotImplementedError: in a child task\n#{__FILE__}/, child)
    assert_match(/NotImplementedError: in a child task\n#{__FILE__}/, grandchild)
    assert_match(/SystemExit/, exited)
    assert_match(/NotImplementedError: in a child task\n#{__FILE__}/, reactor)
  end

  test "a job that is retried once it has ended isn't lost" do
    RetryElsewhereJob.threads, RetryElsewhereJob.gate = [], Thread::Queue.new
    RetryElsewhereJob.perform_later("late")
    drain
    RetryElsewhereJob.gate << true
    RetryElsewhereJob.threads.each(&:join)
    drain
    assert_equal [ "late 1", "late 2" ], Event.names
  end

  class DyingThreadJob < ApplicationJob
    def perform(goes_on)
      Thread.exit
    ensure
      # Either way the thread isn't killed in the end
      Event.create!(name: "rolled back")
      goes_on ? (return) : raise("boom")
    end
  end

  test "a job that kills its thread fails, and the thread isn't used again even if it goes on" do
    [ true, false ].each { |goes_on| DyingThreadJob.perform_later(goes_on) }
    3.times { |item| InsertJob.perform_later(item.to_s) }
    with_worker(threads: 1) { wait_until { Job.count == 2 && Job.failed.count == 2 } }
    assert_equal %w[ 0 1 2 ], Event.names
  end

  test "nor the one of a fiber worker, which stops" do
    [ true, false ].each do |goes_on|
      DyingThreadJob.perform_later(goes_on)
      worker = SteamQueue::Worker.new(fibers: 2, polling_interval: 0.02)
      assert_raises(SteamQueue::Pool::Died) { Timeout.timeout(5) { worker.run } }
      assert_equal %w[ failed ], states
      Job.delete_all
    end
  end

  class InsertJob < ApplicationJob
    def perform(name) = Event.transaction { Event.create!(name: name) }
  end

  class RescuedTimeoutJob < ApplicationJob
    def perform(manually)
      Event.with_connection do |connection|
        connection.execute("BEGIN") if manually
        Event.insert_all!([ { name: "a" } ])
        Timeout.timeout(0.1) { connection.execute("SELECT pg_sleep(1)") }
      end
    rescue Timeout::Error
    end
  end

  test "a query that is cut off inside a transaction left open is noticed" do
    [ true, false ].each { |manually| RescuedTimeoutJob.perform_later(manually) }
    drain
    assert_match(/LeftOpen/, Job.sole.error)
    assert_equal %w[ a ], Event.names
  end

  class SlowToEnqueueJob < ApplicationJob
    before_enqueue { sleep 1.5 }
    def perform = nil
  end

  class LongJob < ApplicationJob
    def perform = sleep(2.5)
  end

  test "a worker whose main loop is held up isn't given up for dead" do
    task = { class: "LostJobsTest::SlowToEnqueueJob", schedule: "every hour" }
    LongJob.perform_later
    with_worker(heartbeat_interval: 0.1, alive_threshold: 0.6, recurring: { task: }) do
      wait_until { Job.running.any? }
      SteamQueue::Recurring::Record.update_all("next_run_at = now()")
      22.times { sleep 0.1; SteamQueue::ProcessRecord.reap(0.6) }
      wait_until { SteamQueue::ExecutionRecord.any? }
      assert_equal %w[ succeeded ], SteamQueue::ExecutionRecord.where("payload->>'job_class' = 'LostJobsTest::LongJob'").pluck(:outcome)
    end
  end
end
