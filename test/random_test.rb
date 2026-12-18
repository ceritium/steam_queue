require "test_helper"

# Random jobs, retried in every way, whose workers, connections, threads and commits fail at random. SEED repeats the jobs of
# a run, but not its failures. ROUNDS=100 is for longer runs.
class RandomTest < SteamQueue::TestCase
  class Boom < StandardError; end
  class Again < StandardError; end
  class Fatal < Exception; end

  # What the jobs can fail with. Anything else would be a bug. Async cancels the jobs of a thread that another one kills.
  EXPECTED = /\A(RandomTest::(Boom|Fatal)|Timeout::|(RuntimeError: )?NotImplementedError|ActiveRecord::|Async::Cancel|SteamQueue::Worker)/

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

  # Each execution does an item, and the job is retried for the next one
  class ItemsJob < ApplicationJob
    cattr_accessor :rate, :worker
    limits_concurrency key: ->(_, _, key) { key }, to: 2
    retry_on Again, wait: 0, attempts: :unlimited

    def perform(id, items, _)
      item = Event.where("name LIKE ?", "#{id} %").count
      return if item >= items

      retried = false
      Event.transaction do
        go_on if retried = rand < 0.5
        fail_at_random
        Event.create!(name: "#{id} #{item}")
        fail_at_random
      end
      go_on if !retried || rand < 0.3
      fail_at_random
    end

    private
      def go_on
        case rand(5)
        when 0 then retry_job(wait: 0)
        when 1 then Event.transaction(requires_new: true) { retry_job(wait: 0); raise ActiveRecord::Rollback }
        when 2 then ActiveJob.perform_all_later(self)
        when 3 then fibers? ? Async { retry_job(wait: 0) }.wait : Thread.new { retry_job(wait: 0) }.join
        when 4 then raise Again
        end
      end

      def fibers? = worker.to_s.include?("fibers")

      def fail_at_random
        return if rand >= rate

        case rand(10)
        when 0 then raise Boom
        when 1 then Event.with_connection { |connection| connection.execute("SELECT 1/0") }
        when 2 then Event.with_connection { |connection| connection.execute("SELECT pg_terminate_backend(pg_backend_pid())") }
        when 3 then Thread.current[:lose_commit] = true
        when 4 then worker.stop
        when 5 then ::Process.kill(:KILL, ::Process.pid) && sleep
        when 6 then raise Timeout::Error
        when 7 then raise Fatal
        when 8 then Async { raise NotImplementedError }.wait
        when 9 then kill_thread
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
  end

  class RetriedItemsJob < ItemsJob
    retry_on StandardError, wait: 0, attempts: 3
    retry_on SteamQueue::Interrupted, wait: 0, attempts: 3
    retry_on Again, wait: 0, attempts: :unlimited
  end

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
    require "async"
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
      ItemsJob.worker = SteamQueue::Worker.new(polling_interval: 0.02, shutdown_timeout: [ 0.05, 5 ].sample, **options)
      ItemsJob.worker.run
    ensure
      exit!
    end
  end

  # Returns the errors of the jobs that failed, which are retried
  def run_until_done(options)
    workers, errors = [], []
    Timeout.timeout(60) do
      until Job.none?
        dead = workers.select { |pid| ::Process.wait(pid, ::Process::WNOHANG) }
        SteamQueue::ProcessRecord.where(pid: dead).ids.each { |id| SteamQueue::ProcessRecord.release(id, crashed: true) }
        workers -= dead
        workers << fork_worker(options) while workers.size < 2

        Job.failed.each { |job| errors << job.error && job.retry! }
        sleep 0.02
      end
    end
    errors
  rescue Timeout::Error
    flunk "SEED=#{@seed}, stuck: #{Job.order(:id).pluck(:id, :state, :process_id, :key, :interruption, :error)}, processes #{SteamQueue::ProcessRecord.pluck(:id, :pid)}, workers #{workers}"
  ensure
    workers.each { |pid| ::Process.kill(:KILL, pid) && ::Process.wait(pid) }
  end

  test "each item is done once, whatever fails" do
    seed = (ENV["SEED"] || Random.new_seed % 1_000_000).to_i
    Integer(ENV["ROUNDS"] || 4).times do |round|
      random = Random.new(@seed = seed + round)
      Event.delete_all
      jobs = Array.new(30) { |id| [ id, random.rand(1..10), "key #{random.rand(8)}" ] }
      jobs.each { |job| [ ItemsJob, RetriedItemsJob ].sample(random: random).perform_later(*job) }
      ItemsJob.rate = random.rand(0.01..0.1)
      errors = run_until_done(round.odd? ? { fibers: 8 } : { threads: 4 })

      assert_empty errors.grep_v(EXPECTED), "SEED=#{@seed}"
      assert_empty Event.with_connection { |connection| connection.select_values("SELECT what FROM violations") }, "SEED=#{@seed}"
      done = Event.names.map { |name| name.split.map(&:to_i) }.group_by(&:first).transform_values { |items| items.map(&:last) }
      jobs.each { |id, items, _| assert_equal (0...items).to_a, done[id], "SEED=#{@seed}, job #{id}" }
    end
  end
end
