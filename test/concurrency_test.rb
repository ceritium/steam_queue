require "test_helper"

class ConcurrencyTest < SteamQueue::TestCase
  KEY = "LimitedJob/a"

  setup do
    SteamQueue::Functions.ensure!
    @process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
  end

  def enqueue(*limits)
    limits.each { |limit| LimitedJob.perform_later("a", limit) }
    Job.admit(100)
  end

  def claim(count = 100) = Job.claim(@process_id, [ "*" ], count).map(&:first)

  test "blocked jobs aren't claimed, and get the slot when one finishes" do
    enqueue 1, 1, 1
    assert_equal %w[ ready blocked blocked ], states

    assert_equal [ 1 ], claim
    assert Job.finish(1, @process_id)
    assert_equal %w[ ready blocked ], states
  end

  test "a new job doesn't overtake the blocked ones" do
    enqueue 1, 1
    Job.finish(claim.first, @process_id)
    enqueue 1
    assert_equal %w[ ready blocked ], states
  end

  test "the latest job sets the limit" do
    enqueue 1, 1, 1
    enqueue 3
    assert_equal %w[ ready ready ready blocked ], states
  end

  test "lowering the limit doesn't hand slots over until there's room" do
    enqueue 2, 2, 2
    claim
    enqueue 1

    Job.finish(1, @process_id)
    assert_equal %w[ running blocked blocked ], states
    Job.finish(2, @process_id)
    assert_equal %w[ ready blocked ], states
  end

  test "set_limit overrides the jobs' limit right away" do
    enqueue 1, 1, 1
    SteamQueue.set_limit(KEY, 2)
    assert_equal %w[ ready ready blocked ], states

    SteamQueue.set_limit(KEY, 0)
    claim.each { |id| Job.finish(id, @process_id) }
    assert_equal %w[ blocked ], states

    SteamQueue.set_limit(KEY, nil)
    assert_equal %w[ ready ], states
  end

  test "set_limit applies to a key that has no jobs yet" do
    SteamQueue.set_limit(KEY, 0)
    Job.sweep_keys
    enqueue 1
    assert_equal %w[ blocked ], states
  end

  test "idle keys are deleted, unless they're in use" do
    enqueue 0
    Job.sweep_keys
    SteamQueue.set_limit(KEY, 1)
    assert_equal %w[ ready ], states

    SteamQueue.set_limit(KEY, nil)
    Job.delete_all
    Job.sweep_keys
    assert_equal 0, ActiveRecord::Base.with_connection { |c| c.select_value("SELECT count(*) FROM steam_queue_keys") }
  end

  test "keys are swept a few at a time" do
    %w[ a b c d e ].each { |key| LimitedJob.perform_later(key) }
    Job.admit(10)
    Job.where(id: [ 1, 3, 4 ]).delete_all
    keys = -> { ActiveRecord::Base.with_connection { |c| c.select_values("SELECT key FROM steam_queue_keys ORDER BY key") } }
    assert_equal "LimitedJob/b", last = Job.sweep_keys("", 2)
    assert_equal 4, keys.call.size
    assert_equal "LimitedJob/d", last = Job.sweep_keys(last, 2)
    assert_nil Job.sweep_keys(last, 2)
    assert_equal %w[ LimitedJob/b LimitedJob/e ], keys.call
  end

  test "a worker sweeps all the keys in a round" do
    ActiveRecord::Base.with_connection { |c| c.execute("INSERT INTO steam_queue_keys (key, job_limit) SELECT 'idle/' || n, 1 FROM generate_series(1, 3500) n") }
    with_worker do |worker|
      worker.instance_variable_set(:@next_sweep, 0)
      wait_until { ActiveRecord::Base.with_connection { |c| c.select_value("SELECT count(*) FROM steam_queue_keys") }.zero? }
    end
  end

  test "a job holding a slot can't be destroyed" do
    enqueue 1, 1
    assert_not Job.find(1).destroy
    assert Job.find(2).destroy
  end

  test "a blocked job with more priority gets the next slot" do
    enqueue 1, 1, 1
    SteamQueue.set_limit(KEY, 1)
    5.times { Job.finish(claim.first, @process_id) && enqueue(1) }
    LimitedJob.set(priority: -1).perform_later("a")
    Job.admit(100)
    Job.finish(claim.first, @process_id)
    assert_equal [ -1 ], Job.ready.pluck(:priority)
    2.times { Job.finish(claim.first, @process_id) }
    assert_equal [ 0 ], Job.ready.pluck(:priority)
  end

  test "a job that gets a slot can be older than all the ones that have one" do
    LimitedJob.set(priority: 1).perform_later("a", 2)
    enqueue 2, 2, 2
    4.times { Job.finish(claim(1).first, @process_id) }
    assert_equal 0, Job.count
  end

  test "a slot isn't lost if its job is deleted with SQL" do
    enqueue 1, 1
    Job.where(id: 1).delete_all
    Job.sweep_keys
    assert_equal %w[ ready ], states
  end

  test "a slot isn't lost if the next job is being destroyed" do
    enqueue 1, 1, 1
    claim
    destroyed = Thread::Queue.new
    thread = Thread.new { Job.transaction { Job.find(2).destroy; destroyed << true; sleep 0.2 } }
    destroyed.pop
    assert_equal 3, Job.finish(1, @process_id)
    thread.join
    assert_equal %w[ ready ], states
  end

  # Finishes the running job, counting the slots, while the block changes another in a transaction
  def finish_during
    ActiveRecord::Base.with_connection { |c| c.execute("UPDATE steam_queue_keys SET recount = true") }
    running = claim.sole
    Job.transaction do
      yield
      Thread.new { Job.finish(running, @process_id) }.tap { |thread| thread.join(0.2) }
    end.join
  end

  test "no blocked job is left behind if a priority changes while a slot is handed over" do
    enqueue 1, 1, 1, 1
    finish_during { Job.find(2).update!(priority: 10) }
    assert_equal [ 3, 4, 2 ], Array.new(3) { claim.sole.tap { |id| Job.finish(id, @process_id) } }

    LimitedJob.set(priority: -50).perform_later("a")
    enqueue 1, 1, 1
    finish_during { Job.find(8).update!(priority: -10) }
    assert_equal 3, Array.new(3) { claim.sole.tap { |id| Job.finish(id, @process_id) } }.uniq.size
    assert_empty Job.all
  end

  test "finishing a job doesn't wait for the next one, and its slot isn't lost" do
    enqueue 2, 2, 2
    claim
    Job.transaction do
      Job.lock.find(3)
      assert_equal 0, Thread.new { Job.finish(1, @process_id) }.value
    end
    SteamQueue::ProcessRecord.reap(60)
    assert_equal %w[ running ready ], states
  end

  test "a key locked for long doesn't stop the jobs of the others, nor the scheduled ones" do
    SteamQueue.set_limit(KEY, 1)
    RecordJob.set(wait: 0.01).perform_later("scheduled")
    %w[ a a b ].each { |key| LimitedJob.perform_later(key) }
    Job.transaction do
      SteamQueue.set_limit(KEY, 2)
      Thread.new { Job.admit(2) while Job.uncached { Job.where(state: %w[ scheduled arriving ]).count } > 2 }.join(5)
      assert_equal %w[ ready arriving arriving ready ], Job.uncached { states }
    end
    Job.admit(10)
    assert_equal %w[ ready ] * 4, states
  end

  test "claims a job that got a slot even if it's before the last one claimed" do
    enqueue 1, 1
    Job.finish(claim.first, @process_id)
    after = Hash.new([ 0, 100 ])
    assert_empty Job.claim(@process_id, [ "*" ], 5, after: after)
    assert_empty Job.claim(@process_id, [ "mailers" ], 5, after: after, granted: [ 2 ])
    assert_equal [ 2 ], Job.claim(@process_id, [ "default" ], 5, after: after, granted: [ 1, 2 ]).map(&:first)
    assert_empty Job.claim(@process_id, [ "*" ], 5, after: after, granted: [ 2 ])
  end

  class SolidQueueJob < ActiveJob::Base
    # What Solid Queue adds to every job
    class_attribute :concurrency_key, :concurrency_on_conflict
  end

  test "rejects the jobs limited by Solid Queue, which would have no limit" do
    SolidQueueJob.perform_later
    SolidQueueJob.concurrency_key = ->(*) { "a" }
    assert_raises(ArgumentError) { SolidQueueJob.perform_later }
    assert_equal 1, Job.count
  ensure
    SolidQueueJob.concurrency_key = nil
  end

  test "a transaction that creates a key only makes the jobs of that key wait" do
    %w[ a b c ].each { |key| LimitedJob.perform_later(key) }
    Job.transaction do
      SteamQueue.set_limit(LimitedJob.concurrency_key_for("b"), 1)
      Thread.new { Job.admit(10) }.join
      assert_equal %w[ ready arriving ready ], Thread.new { states }.value
    end
    Job.admit(10)
    assert_equal %w[ ready ready ready ], states
  end

  test "keys being created by others don't stop admitting for long" do
    12.times { |key| LimitedJob.perform_later(key) }
    Job.transaction do
      12.times { |key| SteamQueue.set_limit(LimitedJob.concurrency_key_for(key), 1) }
      LimitedJob.perform_later("free")
      start = Time.now
      Thread.new { RecordJob.set(wait_until: 1.second.ago).perform_later("a"); Job.admit(10) }.join
      assert_operator Time.now - start, :<, 2
    end
  end
end
