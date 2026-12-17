require "test_helper"
require "active_job/continuable"

# Random jobs, with steps, retries and transactions, whose workers, connections and commits fail at random. SEED repeats the
# jobs of a run, but not its failures. ROUNDS=100 is for longer runs.
class RandomTest < SteamQueue::TestCase
  class Boom < StandardError; end

  def self.items(steps) = steps.sum { |items| [ items, 1 ].max }

  # A commit that is done, but whose response is lost
  module LostCommits
    def commit_db_transaction
      super
      return unless Thread.current[:lose_commit]

      Thread.current[:lose_commit] = nil
      @raw_connection.close
      raise ActiveRecord::ConnectionFailed, "The response was lost"
    end
  end

  module Failures
    cattr_accessor :rate, :worker

    def fail_at_random
      return if rand >= Failures.rate

      case rand(8)
      when 0 then raise Boom
      when 1 then Event.with_connection { |connection| connection.execute("SELECT 1/0") }
      when 2 then Event.with_connection { |connection| connection.execute("SELECT pg_terminate_backend(pg_backend_pid())") }
      when 3 then Thread.current[:lose_commit] = true
      when 4 then Failures.worker.stop
      when 5 then ::Process.kill(:KILL, ::Process.pid) && sleep
      when 6 then raise Timeout::Error
      when 7 then Thread.exit if Failures.worker.to_s.include?("threads")
      end
    end

    # "job item"
    def work(item)
      fail_at_random
      Event.transaction do
        fail_at_random
        Event.create!(name: "#{arguments.first} #{item}")
        fail_at_random
      end
      fail_at_random
    end
  end

  class StepsJob < ApplicationJob
    include ActiveJob::Continuable
    include Failures
    include SteamQueue::Concurrency
    self.resume_options = { wait: 0 }
    limits_concurrency key: ->(_, _, key) { key }, to: 2

    # Each number is a step with that many items, or without a cursor if it's 0
    def perform(_, steps, _)
      steps.each_with_index do |items, index|
        first = RandomTest.items(steps.take(index))
        next step(:"step_#{index}") { work(first) } if items.zero?

        step(:"step_#{index}", start: 0, isolated: items == 1) do |step|
          while step.cursor < items
            work(first + step.cursor)
            step.advance!
          end
        end
      end
    end
  end

  class RetriedStepsJob < StepsJob
    retry_on StandardError, wait: 0, attempts: 3
    retry_on SteamQueue::Interrupted, wait: 0, attempts: 3
  end

  class UnresumedStepsJob < RetriedStepsJob
    self.resume_errors_after_advancing = false
  end

  # Each execution does an item, and enqueues the next one in its transaction
  class ChainJob < ApplicationJob
    include Failures
    include SteamQueue::Concurrency
    limits_concurrency key: ->(_, _, key) { key }, to: 2
    retry_on Boom, wait: 0, attempts: :unlimited

    def perform(id, steps, _)
      item = Event.where("name LIKE ?", "#{id} %").distinct.count(:name)
      return if item == RandomTest.items(steps)

      Event.transaction do
        work(item)
        retry_job(wait: 0)
        fail_at_random
      end
      fail_at_random
    end
  end

  JOBS = [ StepsJob, RetriedStepsJob, UnresumedStepsJob, ChainJob ]

  setup { ActiveRecord::ConnectionAdapters::PostgreSQLAdapter.prepend(LostCommits) }

  def fork_worker(options)
    ActiveRecord::Base.connection_handler.clear_all_connections!
    fork do
      $stderr.reopen(File::NULL)
      srand
      Failures.worker = SteamQueue::Worker.new(polling_interval: 0.02, shutdown_timeout: [ 0.05, 5 ].sample, **options)
      Failures.worker.run
    ensure
      exit!
    end
  end

  def run_until_done(options)
    workers = []
    Timeout.timeout(120) do
      until Job.none? && SteamQueue::Batch.unsettled.none?
        dead = workers.select { |pid| ::Process.wait(pid, ::Process::WNOHANG) }
        SteamQueue::ProcessRecord.where(pid: dead).ids.each { |id| SteamQueue::ProcessRecord.release(id, crashed: true) }
        workers -= dead
        workers << fork_worker(options) while workers.size < 2

        assert_empty Job.group(:active_job_id).having("count(*) > 1").count, "There are two copies of a job"
        assert_empty Job.where(state: %w[ ready running ]).where.not(key: nil).group(:key).having("count(*) > 2").count, "A limit was exceeded"
        Job.failed.each(&:retry!)
        sleep 0.02
      end
    end
  ensure
    workers.each { |pid| ::Process.kill(:KILL, pid) && ::Process.wait(pid) }
  end

  test "nothing is lost, skipped or repeated, but the item that was cut off" do
    seed = (ENV["SEED"] || Random.new_seed % 1_000_000).to_i
    Integer(ENV["ROUNDS"] || 4).times do |round|
      random = Random.new(seed + round)
      Event.delete_all
      jobs = Array.new(30) { |id| [ id, Array.new(random.rand(1..3)) { random.rand(6) }, "key #{random.rand(8)}" ] }
      batches = jobs.each_slice(5).map do |slice|
        SteamQueue::Batch.enqueue(on_finish: RecordJob.new("finished")) { slice.each { |job| JOBS.sample(random: random).perform_later(*job) } }
      end
      Failures.rate = random.rand(0.01..0.1)
      run_until_done(round.odd? ? { fibers: 8 } : { threads: 4 })

      done = Event.order(:id).pluck(:name).grep(/\A\d/).map { |name| name.split.map(&:to_i) }.group_by(&:first).transform_values { |items| items.map(&:last) }
      jobs.each do |id, steps, _|
        message = "SEED=#{seed + round}, job #{id}, steps #{steps}: #{done[id]}"
        assert_equal (0...RandomTest.items(steps)).to_a, done[id].uniq, message
        assert done[id].each_cons(2).all? { |before, after| after == before || after == before + 1 }, message
      end
      assert batches.all? { |batch| batch.reload.finished? }, "SEED=#{seed + round}"
    end
  end
end
