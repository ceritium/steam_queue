require "test_helper"

class EnqueueTest < SteamQueue::TestCase
  test "a job is enqueued with the caller's transaction" do
    ActiveRecord::Base.transaction do
      RecordJob.perform_later("a")
      raise ActiveRecord::Rollback
    end
    assert_empty states

    ActiveRecord::Base.transaction { RecordJob.perform_later("b") }
    assert_equal %w[ ready ], states
  end

  test "sets the initial state" do
    job = RecordJob.perform_later("a")
    RecordJob.set(wait: 1.hour).perform_later("a")
    LimitedJob.perform_later("a", 3)

    assert_equal Job.first.id, job.provider_job_id
    assert_equal %w[ ready scheduled arriving ], states
    assert_equal [ "LimitedJob/a", 3 ], Job.last.then { |last| [ last.key, last.key_limit ] }
  end

  test "enqueues in bulk" do
    jobs = [ RecordJob.new("a"), LimitedJob.new("b") ]
    ActiveJob.perform_all_later(jobs)

    assert_equal Job.order(:id).pluck(:active_job_id, :id), jobs.map { |job| [ job.job_id, job.provider_job_id ] }
    assert jobs.all?(&:successfully_enqueued?)
  end

  test "a job without the name of a queue goes to the default one" do
    [ nil, "", " " ].each do |name|
      RecordJob.new("a").tap { |job| job.queue_name = name }.enqueue
      ActiveJob.perform_all_later(RecordJob.new("a").set(queue: name))
    end
    assert_equal [ "default" ], Job.distinct.pluck(:queue)
    assert_equal 6, Job.count
  end

  test "stores arguments with null bytes" do
    RecordJob.perform_later("a\0b")
    assert_equal %w[ ready ], states
  end

  test "rejects an invalid limit" do
    [ -1, 1.5, nil, "2" ].each do |limit|
      assert_raises(ArgumentError) { LimitedJob.perform_later("a", limit) }
      assert_raises(ArgumentError) { SteamQueue.set_limit("LimitedJob/a", limit) } if limit
    end
  end

  test "a nil key doesn't limit the job" do
    LimitedJob.perform_later(nil)
    assert_equal %w[ ready ], states
  end

  test "open transactions enqueueing the same keys in opposite order don't wait for each other or for workers" do
    inserted = Array.new(2) { Concurrent::Event.new }
    release = Concurrent::Event.new
    threads = [ %w[ one two ], %w[ two one ] ].each_with_index.map do |(first, second), index|
      Thread.new do
        ActiveRecord::Base.transaction do
          LimitedJob.perform_later(first)
          inserted[index].set
          inserted[1 - index].wait(5)
          LimitedJob.perform_later(second)
          release.wait(5)
        end
      end
    end
    assert inserted.all? { |event| event.wait(5) }

    started = Time.now
    LimitedJob.perform_later("one")
    drain
    assert_operator Time.now - started, :<, 2
    assert_equal %w[ one ], Event.names

    release.set
    threads.each(&:join)
    drain
    assert_equal %w[ one one one two two ], Event.names.sort
  end
end
