require "test_helper"

# The functions run with a plan that doesn't know their arguments, which can read the whole table.
# That only shows with many jobs waiting, so this counts the rows they read.
class BacklogTest < SteamQueue::TestCase
  SIZE = 20_000

  def insert(state, analyze: true, **extra)
    columns = { queue: "'default'", state: Job.states.fetch(state.to_s), payload: "'{}'", active_job_id: "i" }.merge(extra)
    execute "INSERT INTO steam_queue_jobs (#{columns.keys.join(", ")}) SELECT #{columns.values.join(", ")} FROM generate_series(1, #{SIZE}) i"
    execute "VACUUM ANALYZE steam_queue_jobs" if analyze
  end

  def execute(sql) = Job.with_connection { |connection| connection.execute(sql) }

  def assert_reads_few_rows(limit = 500)
    # From the table and from each index, dead rows included
    read = -> { Job.with_connection { |c| c.uncached { c.select_value("SELECT sum(pg_stat_get_xact_tuples_returned(oid)) FROM pg_class WHERE relname ~ 'steam_queue_jobs'") } } }
    Job.transaction do
      before = read.call
      yield
      assert_operator read.call - before, :<, limit
    end
  end

  def with_old_transaction
    started, finish = Thread::Queue.new, Thread::Queue.new
    reader = Thread.new { Job.transaction(isolation: :repeatable_read) { Job.count; started << true; finish.pop } }
    started.pop
    yield
  ensure
    finish << true
    reader.join
  end

  test "claiming" do
    insert :ready
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    { [ "*" ] => 5, [ "default" ] => 5, [ "mailers" ] => 0, [ "mailers", "default" ] => 5 }.each do |queues, count|
      assert_reads_few_rows { assert_equal count, Job.claim(process_id, queues, 5).size }
    end
  end

  test "claiming after the last job and finishing, with an old transaction that keeps the claimed ones from being vacuumed" do
    with_old_transaction do
      insert :ready
      process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
      last = Job.claim(process_id, [ "*" ], 10_000).last.values_at(2, 0)
      [ [ "*" ], [ "mailers", "default" ], [ [ "mailers", "default" ] ], [ "mailers", "*" ] ].each do |queues|
        assert_reads_few_rows { assert_operator Job.claim(process_id, queues, 5, after: Hash.new(last)).first.first, :>, last.last }
      end
      assert_reads_few_rows { assert Job.finish(last.last, process_id) }
    end
  end

  class SlowRecordJob < RecordJob
    def perform(name) = sleep(0.02).then { super }
  end

  test "a job with more priority doesn't wait for the rest" do
    # They'd take 20 s
    ActiveJob.perform_all_later(Array.new(1000) { SlowRecordJob.new("low").set(priority: 5) })
    with_worker(threads: 1) do
      wait_until { Event.count > 20 }
      RecordJob.set(priority: 1).perform_later("high")
      wait_until(15) { Event.exists?(name: "high") }
    end
    assert Job.exists?(priority: 5)
  end

  test "asking whether there are jobs, with a plan made when there were none" do
    execute "VACUUM ANALYZE steam_queue_jobs"
    Job.with_connection do
      6.times { assert_equal false, Job.pending? }
      { failed: false, blocked: false, running: false, scheduled: true, arriving: true, ready: true }.each do |state, pending|
        execute "TRUNCATE steam_queue_jobs"
        assert_equal false, Job.pending?
        insert :failed, analyze: false
        insert state, analyze: false, run_at: "now()" if state != :failed
        assert_reads_few_rows(50) { assert_equal pending, Job.pending?, state }
      end
    end
  end

  test "looking for jobs and claiming them, with plans made when sorting them looked cheap" do
    insert :failed, analyze: false, priority: "random() * 1000"
    execute "ANALYZE steam_queue_jobs"
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    Job.with_connection do
      assert_equal false, Job.pending?
      assert_empty Job.claim(process_id, [ "*" ], 5)
      insert :ready, analyze: false, priority: "random() * 1000"
      assert_reads_few_rows(50) { assert Job.pending? }
      assert_reads_few_rows(50) { assert_equal 5, Job.claim(process_id, [ "*" ], 5).size }
    end
  end

  test "admitting scheduled jobs" do
    insert :scheduled, run_at: "now()"
    assert_reads_few_rows { assert_equal 50, Job.admit(50) }
  end

  test "admitting a job with a key, when PostgreSQL doesn't know yet that many are blocked" do
    RecordJob.perform_later("a")
    Job.admit(1)
    execute "VACUUM ANALYZE steam_queue_jobs"
    insert :blocked, key: "'k' || i % 100", key_limit: 1, analyze: false
    LimitedJob.perform_later("a")
    assert_reads_few_rows { assert_equal 1, Job.admit(50) }
    assert_equal 2, Job.ready.count
  end

  test "granting slots" do
    insert :blocked, key: "'k'", key_limit: 1
    execute "INSERT INTO steam_queue_keys (key, job_limit, recount) VALUES ('k', 5, true)"
    assert_reads_few_rows { SteamQueue::ProcessRecord.reap(60) }
    assert_equal 5, Job.ready.count

    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    id, = Job.claim(process_id, [ "*" ], 1).sole
    assert_reads_few_rows { Job.finish(id, process_id) }
    # The finished job gave its slot to the next one
    assert_equal 5, Job.ready.count
  end
end
