require "test_helper"

# The functions run with a plan that doesn't know their arguments, which can read the whole table.
# That only shows with many jobs waiting, so this counts the rows they read.
class BacklogTest < SteamQueue::TestCase
  SIZE = 20_000

  def insert(state, extra = {})
    columns = { queue: "'default'", state: Job.states.fetch(state.to_s), payload: "'{}'", active_job_id: "i" }.merge(extra)
    execute "INSERT INTO steam_queue_jobs (#{columns.keys.join(", ")}) SELECT #{columns.values.join(", ")} FROM generate_series(1, #{SIZE}) i"
    execute "VACUUM ANALYZE steam_queue_jobs"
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

  test "handing a slot over, with an old transaction that keeps the finished jobs of the key from being vacuumed" do
    with_old_transaction do
      insert :blocked, key: "'k'", key_limit: 1
      SteamQueue.set_limit("k", 1)
      process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
      after, next_id = [ 0, 0 ], 1
      run = proc do
        id, priority = Job.claim(process_id, [ "*" ], 1, after: Hash.new(after), granted: [ next_id ]).sole.values_at(0, 2)
        after, next_id = [ priority, id ], Job.finish(id, process_id)
      end
      3000.times(&run)
      # Each one reads the jobs finished since the last count, which is about 1 of every 64
      assert_reads_few_rows(200 * 500) { 200.times(&run) }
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

  test "admitting scheduled jobs" do
    insert :scheduled, run_at: "now()"
    assert_reads_few_rows { assert_equal 50, Job.admit(50) }
  end

  test "granting slots" do
    insert :blocked, key: "'k'", key_limit: 1
    assert_reads_few_rows { SteamQueue.set_limit("k", 5) }
    assert_equal 5, Job.ready.count

    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    id, = Job.claim(process_id, [ "*" ], 1).sole
    assert_reads_few_rows { Job.finish(id, process_id) }
    # The finished job gave its slot to the next one
    assert_equal 5, Job.ready.count
  end
end
