require "test_helper"
require "active_job/continuable"

# Random jobs, with steps, retries and transactions, whose workers, connections and commits fail at random. SEED repeats the
# jobs of a run, but not its failures. ROUNDS=100 is for longer runs.
class RandomTest < SteamQueue::TestCase
  class Boom < StandardError; end
  class Fatal < Exception; end

  # What the jobs can fail with. Anything else would be a bug.
  EXPECTED = /\A(RandomTest::|Timeout::|ActiveRecord::|SteamQueue::(Worker|Execution::Lost))/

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

      case rand(10)
      when 0 then raise Boom
      when 1 then Event.with_connection { |connection| connection.execute("SELECT 1/0") }
      when 2 then Event.with_connection { |connection| connection.execute("SELECT pg_terminate_backend(pg_backend_pid())") }
      when 3 then Thread.current[:lose_commit] = true
      when 4 then Failures.worker.stop
      when 5 then ::Process.kill(:KILL, ::Process.pid) && sleep
      when 6 then raise Timeout::Error
      when 7 then raise Fatal
      when 8, 9 then kill_thread if Failures.worker.to_s.include?("threads")
      end
    end

    # The thread can go on, if something else happens while it dies
    def kill_thread
      how = rand(3)
      Thread.exit
    ensure
      raise Boom if how == 1
      return if how == 2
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

  class FailingJob < ApplicationJob
    include Failures
    limits_concurrency key: ->(_, _, key) { key }, to: 2
  end

  class StepsJob < FailingJob
    include ActiveJob::Continuable
    self.resume_options = { wait: 0 }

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

  # With a cursor that is changed in place
  class SameCursorJob < RetriedStepsJob
    def perform(_, steps, _)
      step(:all, start: [ 0 ]) do |step|
        cursor = step.cursor
        while cursor[0] < RandomTest.items(steps)
          work(cursor[0])
          cursor[0] += 1
          step.set!(cursor)
        end
      end
    end
  end

  # Each execution does an item, and retries the job in its transaction, in one that can be rolled back, or twice
  class ChainJob < FailingJob
    retry_on Boom, wait: 0, attempts: :unlimited

    def perform(id, steps, _)
      item = Event.where("name LIKE ?", "#{id} %").distinct.count(:name)
      return if item == RandomTest.items(steps)

      Event.transaction do
        Event.transaction(requires_new: true) do
          retry_job(wait: 0)
          raise ActiveRecord::Rollback if rand < 0.5
        end
        work(item)
        fail_at_random
      end
      retry_job(wait: 0) if rand < 0.5
      fail_at_random
    end
  end

  JOBS = [ StepsJob, RetriedStepsJob, UnresumedStepsJob, SameCursorJob, ChainJob ]

  # Looking from time to time would miss what lasts a moment
  CHECKS = <<~SQL
    CREATE TABLE violations (what text);
    CREATE FUNCTION check_copies() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      INSERT INTO violations SELECT 'Two copies of ' || NEW.active_job_id FROM steam_queue_jobs WHERE active_job_id = NEW.active_job_id AND id <> NEW.id;
      RETURN NULL;
    END $$;
    CREATE FUNCTION check_limit() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      INSERT INTO violations SELECT 'The limit of ' || NEW.key || ' was exceeded'
        FROM steam_queue_jobs WHERE key = NEW.key AND state IN (1, 3) HAVING count(*) > NEW.key_limit;
      RETURN NULL;
    END $$;
    CREATE TRIGGER check_copies AFTER INSERT ON steam_queue_jobs FOR EACH ROW EXECUTE FUNCTION check_copies();
    CREATE TRIGGER check_limit AFTER UPDATE OF state ON steam_queue_jobs FOR EACH ROW WHEN (NEW.state IN (1, 3)) EXECUTE FUNCTION check_limit();
  SQL

  setup do
    ActiveRecord::ConnectionAdapters::PostgreSQLAdapter.prepend(LostCommits)
    Event.with_connection { |connection| connection.execute(CHECKS) }
  end

  teardown do
    Event.with_connection { |connection| connection.execute("DROP TABLE violations; DROP FUNCTION check_copies, check_limit CASCADE") }
  end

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

  # Returns the errors of the jobs that failed, which are retried
  def run_until_done(options)
    workers, errors = [], []
    Timeout.timeout(120) do
      until Job.none? && SteamQueue::Batch.unsettled.none?
        dead = workers.select { |pid| ::Process.wait(pid, ::Process::WNOHANG) }
        SteamQueue::ProcessRecord.where(pid: dead).ids.each { |id| SteamQueue::ProcessRecord.release(id, crashed: true) }
        workers -= dead
        workers << fork_worker(options) while workers.size < 2

        Job.failed.each { |job| errors << job.error && job.retry! }
        sleep 0.02
      end
    end
    errors
  ensure
    workers.each { |pid| ::Process.kill(:KILL, pid) && ::Process.wait(pid) }
  end

  def items_by_job(names) = names.map { |name| name.split.map(&:to_i) }.group_by(&:first).transform_values { |items| items.map(&:last) }

  test "nothing is lost, skipped or repeated, but the item that was cut off" do
    seed = (ENV["SEED"] || Random.new_seed % 1_000_000).to_i
    Integer(ENV["ROUNDS"] || 4).times do |round|
      random = Random.new(seed + round)
      [ Event, SteamQueue::ExecutionRecord ].each(&:delete_all)
      jobs = Array.new(30) { |id| [ id, Array.new(random.rand(1..3)) { random.rand(6) }, "key #{random.rand(8)}" ] }
      batches = jobs.each_slice(5).map do |slice|
        SteamQueue::Batch.enqueue(on_finish: RecordJob.new("finished")) { slice.each { |job| JOBS.sample(random: random).perform_later(*job) } }
      end
      Failures.rate = random.rand(0.01..0.1)
      errors = run_until_done(round.odd? ? { fibers: 8 } : { threads: 4 })

      assert_empty errors.grep_v(EXPECTED), "SEED=#{seed + round}"
      assert_empty Event.with_connection { |connection| connection.select_values("SELECT what FROM violations") }, "SEED=#{seed + round}"
      done = items_by_job(Event.order(:id).pluck(:name).grep(/\A\d/))
      executions = SteamQueue::ExecutionRecord.pluck(:payload).map { |payload| payload["arguments"].first }.tally
      jobs.each do |id, steps, _|
        message = "SEED=#{seed + round}, job #{id}, steps #{steps}, #{executions[id]} executions: #{done[id]}"
        assert_equal (0...RandomTest.items(steps)).to_a, done[id].uniq, message
        assert_equal done[id].sort, done[id], message
        # Each execution can repeat only the item that the one before didn't end
        assert_operator done[id].size - done[id].uniq.size, :<, executions[id], message
      end
      assert batches.all? { |batch| batch.reload.finished? }, "SEED=#{seed + round}"
    end
  end
end
