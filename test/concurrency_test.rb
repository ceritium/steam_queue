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
end
