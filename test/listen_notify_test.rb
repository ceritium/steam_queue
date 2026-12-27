require "test_helper"

class ListenNotifyTest < SteamQueue::TestCase
  setup { SteamQueue.listen_notify = true }
  teardown { SteamQueue.listen_notify = false }

  # The queues notified while the block runs
  def notifications
    ActiveRecord::Base.connection_pool.checkout.then do |connection|
      connection.execute("LISTEN steam_queue")
      Thread.new { yield }.join
      queues = []
      nil while connection.raw_connection.wait_for_notify(0.2) { |_, _, queue| queues << queue }
      queues
    ensure
      connection.execute("UNLISTEN *")
      ActiveRecord::Base.connection_pool.checkin(connection)
    end
  end

  # Far sooner than the next poll. If the machine is slow the worker backs off for seconds.
  def assert_runs_soon(name, within: 5)
    started = Time.now
    wait_until { Event.exists?(name: name) }
    assert_operator Time.now - started, :<, within
  end

  def listener_pids
    ActiveRecord::Base.with_connection do |connection|
      connection.uncached { connection.select_values("SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND query IN ('LISTEN steam_queue', 'SELECT 1')") }
    end
  end

  test "notifies once per queue when the transaction is committed" do
    queues = notifications do
      ActiveRecord::Base.transaction do
        3.times { RecordJob.perform_later("a") }
        ActiveRecord::Base.transaction(requires_new: true) { RecordJob.set(queue: "low").perform_later("a") }
        assert_empty notifications { }
      end
    end
    assert_equal %w[ default low ], queues.sort
  end

  test "notifies right away without a transaction" do
    assert_equal %w[ default default ], notifications { 2.times { RecordJob.perform_later("a") } }
  end

  test "doesn't notify jobs that can't run yet, rolled back, or with the option disabled" do
    assert_empty(notifications do
      RecordJob.set(wait: 1.hour).perform_later("a")
      ActiveRecord::Base.transaction { RecordJob.perform_later("a") and raise ActiveRecord::Rollback }
      SteamQueue.listen_notify = false
      RecordJob.perform_later("a")
    end)
  end

  test "notifies the jobs that are retried, or run before their time" do
    %w[ a b c d e ].each { |queue| RecordJob.set(queue: queue, wait: 1.hour).perform_later(queue) }
    scheduled, *failed = Job.order(:id).to_a
    Job.where(id: failed).update_all(state: :failed, run_at: nil)
    failed.each(&:reload)

    assert_equal %w[ a ], notifications { scheduled.run_now! }
    assert_equal %w[ b ], notifications { failed.first.retry! }
    assert_equal %w[ c ], notifications { Job.order(:id).limit(1).retry_all }
    assert_equal %w[ d e ], notifications { Job.retry_all }.sort
    assert_empty notifications { Job.retry_all }
  end

  test "a failed notification doesn't make enqueueing fail" do
    call = SteamQueue::Functions.method(:call)
    SteamQueue::Functions.singleton_class.silence_redefinition_of_method(:call)
    SteamQueue::Functions.define_singleton_method(:call) { |*| raise ActiveRecord::ConnectionFailed }
    assert RecordJob.perform_later("a").successfully_enqueued?
  ensure
    SteamQueue::Functions.singleton_class.silence_redefinition_of_method(:call)
    SteamQueue::Functions.define_singleton_method(:call, call)
  end

  test "a notification that comes too soon after looking at all the queues isn't put off until the next poll" do
    claim = Job.method(:claim)
    slow = ->(*args, **options) { sleep 0.02 if options.empty?; claim.call(*args, **options) }
    stub(Job, :claim, slow) do
      with_worker(threads: 2, polling_interval: 30) do
        wait_until { listener_pids.any? }
        sleep 0.3
        RecordJob.perform_later("a")
        assert_runs_soon "a"
        RecordJob.set(priority: -1).perform_later("b")
        assert_runs_soon "b"
      end
    end
  end

  test "runs the jobs that another worker admitted while it waited for its turn" do
    with_worker(threads: 2, polling_interval: 30) do
      wait_until { listener_pids.any? }
      sleep 0.3
      Job.transaction do
        SteamQueue::Functions.call("pg_advisory_xact_lock(hashtext('steam_queue'), 1)")
        Thread.new { LimitedJob.perform_later("a") }.join
        # The worker looks for it, and can't admit it
        sleep 0.3
        assert_equal 1, Job.admit(10)
      end
      assert_runs_soon "a"
    end
  end

  class DirectRecord < ActiveRecord::Base
    self.abstract_class = true
  end

  test "can listen on another connection, for when the others go through a pooler" do
    DirectRecord.establish_connection(ActiveRecord::Base.connection_db_config.configuration_hash.merge(variables: { application_name: "direct" }))
    SteamQueue.listen_with = "ListenNotifyTest::DirectRecord"
    with_worker(threads: 2, polling_interval: 30) do
      wait_until { listener_pids.any? }
      names = ActiveRecord::Base.with_connection { |c| c.select_values("SELECT application_name FROM pg_stat_activity WHERE pid IN (#{listener_pids.join(", ")})") }
      assert_equal [ "direct" ], names
      sleep 0.2
      RecordJob.perform_later("a")
      assert_runs_soon "a"
    end
  ensure
    SteamQueue.listen_with = nil
    DirectRecord.remove_connection
  end

  { threads: 2, fibers: 2 }.each do |pool, size|
    test "wakes up the worker, also after losing the connection, with #{pool}" do
      with_worker(pool => size, queues: "default", polling_interval: 30) do
        wait_until { listener_pids.any? }
        sleep 0.2
        RecordJob.perform_later("a")
        assert_runs_soon "a"
        LimitedJob.perform_later("limited")
        assert_runs_soon "limited"

        lost = listener_pids
        SteamQueue::Functions.call("pg_terminate_backend(?)", lost.first)
        wait_until { (listener_pids - lost).any? }
        sleep 0.2
        RecordJob.perform_later("b")
        assert_runs_soon "b"

        RecordJob.set(queue: "other").perform_later("c")
        sleep 0.3
        assert_equal %w[ ready ], states
      end
      assert_empty listener_pids
    end
  end
end
