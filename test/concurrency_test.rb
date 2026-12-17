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
    SteamQueue::ProcessRecord.reap(60, 3)
    enqueue 1
    assert_equal %w[ blocked ], states
  end

  test "idle keys are deleted, unless they're in use" do
    enqueue 0
    SteamQueue::ProcessRecord.reap(60, 3)
    SteamQueue.set_limit(KEY, 1)
    assert_equal %w[ ready ], states

    SteamQueue.set_limit(KEY, nil)
    Job.delete_all
    SteamQueue::ProcessRecord.reap(60, 3)
    assert_equal 0, ActiveRecord::Base.with_connection { |c| c.select_value("SELECT count(*) FROM steam_queue_keys") }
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
    SteamQueue::ProcessRecord.reap(60, 3)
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

  test "claims a job that got a slot even if it's before the last one claimed" do
    enqueue 1, 1
    Job.finish(claim.first, @process_id)
    after = [ 0, 100 ]
    assert_empty Job.claim(@process_id, [ "*" ], 5, after: after)
    assert_empty Job.claim(@process_id, [ "mailers" ], 5, after: after, granted: [ 2 ])
    assert_equal [ 2 ], Job.claim(@process_id, [ "default" ], 5, after: after, granted: [ 1, 2 ]).map(&:first)
    assert_empty Job.claim(@process_id, [ "*" ], 5, after: after, granted: [ 2 ])
  end
end
