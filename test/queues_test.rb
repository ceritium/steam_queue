require "test_helper"

class QueuesTest < SteamQueue::TestCase
  class SlowJob < RecordJob
    def perform(name) = (sleep 0.02; super)
  end

  def enqueue(*queues, **options)
    queues.each { |queue| RecordJob.set(queue:, **options).perform_later(queue) }
  end

  def groups(*list, known: []) = SteamQueue::Queues.new(list).groups(known)

  # The queues of the jobs in the order they run
  def work_on(*list, until_done: Job.count)
    with_worker(queues: list, threads: 1) { wait_until { Event.count >= until_done } and sleep 0.15 }
    Event.names
  end

  test "groups by name, pattern and the rest" do
    enqueue "a", "mailers_b", "mailers_a", "critical"
    assert_equal [ [ "critical" ], %w[ mailers_a mailers_b ], [ "*" ] ], groups("critical", "mailers_*", "*")
    assert_equal [ %w[ a critical mailers_a ] ], groups("*", "-mailers_b")
    assert_equal [ %w[ a critical ] ], groups("-mailers_*")
    assert_equal [ [ "mailers_b" ], [ "mailers_a" ] ], groups("mailers_b", "mailers_*")
    assert_equal [ [ "mailers_a" ], [ "b" ] ], groups("mailers_*", "b", "mailers_b", "-mailers_b")
    assert_equal [ [ "*" ] ], groups("*", "a", "mailers_*")
    assert_empty groups("none_*")
  end

  test "the * can be anywhere, and nothing else is special" do
    enqueue "eu_x_mail", "us_mail", "eu_mail", "eu_mails", "a.b", "axb", "a[b", "two\nlines"
    assert_equal [ %w[ eu_x_mail ] ], groups("eu_*_mail")
    assert_equal [ %w[ eu_mail eu_x_mail us_mail ] ], groups("*_mail").map(&:sort)
    assert_equal [ %w[ a.b ] ], groups("*.b")
    assert_equal [ [ "a[b" ] ], groups("*[b")
    assert_equal [ [ "two\nlines" ] ], groups("two*s")
  end

  test "finds only the queues with jobs ready, and the known ones" do
    enqueue "m_later", wait: 1.hour
    enqueue "m_ready"
    assert_equal [ %w[ m_ready ] ], groups("m_*")
    assert_equal [ %w[ m_known m_ready ] ], groups("m_*", known: %w[ m_known other ]).map(&:sort)
  end

  test "rejects empty names and lists in a string" do
    assert_raises(ArgumentError) { SteamQueue::Queues.new([ "a", "" ]) }
    assert_raises(ArgumentError) { SteamQueue::Queues.new("-") }
    assert_raises(ArgumentError) { SteamQueue::Queues.new("a, b") }
  end

  test "takes jobs in the order of the list, and by priority inside each entry" do
    enqueue "low", "other", priority: -5
    enqueue "mailers_a", priority: 2
    enqueue "mailers_b", priority: 1
    enqueue "critical", priority: 9
    assert_equal %w[ critical mailers_b mailers_a other low ], work_on("critical", "mailers_*", "other", "*")
  end

  test "the rest of the queues are mixed by priority" do
    enqueue "a", priority: 2
    enqueue "b", priority: 1
    enqueue "critical", priority: 9
    assert_equal %w[ critical b a ], work_on("critical", "*")
  end

  test "each job is claimed once even if its queue is in several entries" do
    enqueue "a", "a", "b"
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    assert_equal %w[ a a b ], Job.claim(process_id, [ "a", "*" ], 10).map(&:last)
  end

  # The jobs of a claim when another one of some jobs hasn't committed yet
  def claim_during_another(queues, size)
    ids = Array.new(2) { SteamQueue::ProcessRecord.register(SecureRandom.uuid) }
    Job.transaction do
      assert_equal size, Job.claim(ids.first, queues, size).size
      Thread.new { Job.claim(ids.last, queues, 5).map(&:first) }.join(5)&.value
    end
  end

  test "a claim takes the jobs that another one at the same time leaves, without waiting for it" do
    [ [ %w[ m_a m_b ] ], %w[ m_a m_b ], [ "*" ], [ [ "m_a" ], "*" ] ].each do |queues|
      Job.delete_all
      enqueue(*%w[ m_a m_b ] * 5)
      assert_equal 5, claim_during_another(queues, 5)&.size, queues.inspect
    end
  end

  test "a claim finds the next jobs by priority even if others are claiming many before them" do
    50.times { |i| enqueue %w[ m_a m_b m_b ][i % 3], priority: 50 - i }
    expected = Job.order(:priority).ids[40, 5]
    assert_equal expected, claim_during_another([ %w[ m_a m_b ] ], 40)
  end

  test "leaves queues out, also those that appear later" do
    enqueue "llm", "a"
    with_worker(queues: [ "*", "-llm*" ], threads: 1) do
      wait_until { Event.count == 1 }
      enqueue "llm_big", "b"
      wait_until { Event.count == 2 } and sleep 0.15
    end
    assert_equal %w[ a b ], Event.names
    assert_equal %w[ llm llm_big ], Job.ready.order(:id).pluck(:queue)
  end

  test "a job in an important queue goes before those that were waiting" do
    # They'd take 20 s
    ActiveJob.perform_all_later(Array.new(1000) { SlowJob.new("low").set(queue: "low") })
    with_worker(queues: [ "critical", "low" ], threads: 1) do
      wait_until { Event.count > 3 }
      enqueue "critical"
      wait_until(15) { Event.exists?(name: "critical") }
    end
    assert Job.exists?(queue: "low")
  end

  test "jobs that wait for a slot in a queue found with a pattern" do
    30.times { LimitedJob.set(queue: "keyed_a").perform_later("k") }
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    drain(queues: "keyed_*", polling_interval: 1)
    assert_equal 30, Event.count
    # Without waiting for the next poll each time
    assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 2
  end

  test "idle workers are only notified about their queues" do
    queues = SteamQueue::Queues.new([ "a", "m_*", "-m_x" ])
    assert_equal [ true, true, false, false ], %w[ a m_y m_x b ].map { |queue| queues.include?(queue) }
  end
end
