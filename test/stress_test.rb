require "test_helper"

# Real worker processes killed at random while transactions enqueue with crossed keys and limits change.
# Triggers log every limit and granted slot, so the check doesn't depend on the code under test.
class StressTest < SteamQueue::TestCase
  KEYS = 10
  PRODUCERS = 5
  TRANSACTIONS = Integer(ENV.fetch("STRESS", 100))
  KILLS = 10

  class StressJob < ApplicationJob
    limits_concurrency key: ->(key, _) { key }, to: ->(_, limit) { limit }

    def perform(key, _limit)
      run = Run.create!(job_id: provider_job_id, key: "#{self.class.name}/#{key}", pid: Process.pid)
      sleep rand * 0.01
      Run.where(id: run.id).update_all("ended_at = clock_timestamp()")
    end
  end

  class Run < ActiveRecord::Base
    self.table_name = "stress_runs"
  end

  setup do
    execute <<~SQL
      DROP TABLE IF EXISTS stress_runs, stress_limits, stress_grants;
      CREATE TABLE stress_runs (id bigserial PRIMARY KEY, job_id bigint, key text, pid int,
        started_at timestamptz DEFAULT clock_timestamp(), ended_at timestamptz);
      CREATE TABLE stress_limits (id bigserial PRIMARY KEY, key text, value int, at timestamptz DEFAULT clock_timestamp());
      CREATE TABLE stress_grants (job_id bigint PRIMARY KEY, at timestamptz DEFAULT clock_timestamp());
      CREATE INDEX ON stress_runs (key, started_at);
      CREATE INDEX ON stress_limits (key, at);
      CREATE OR REPLACE FUNCTION stress_log_limit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO stress_limits (key, value) VALUES (NEW.key, coalesce(NEW.limit_override, NEW.job_limit)); RETURN NULL; END $$;
      CREATE OR REPLACE FUNCTION stress_log_grant() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO stress_grants (job_id) VALUES (NEW.id); RETURN NULL; END $$;
      CREATE TRIGGER stress_limit AFTER INSERT OR UPDATE ON steam_queue_keys FOR EACH ROW EXECUTE FUNCTION stress_log_limit();
      CREATE TRIGGER stress_grant AFTER UPDATE ON steam_queue_jobs FOR EACH ROW
        WHEN (OLD.state = 2 AND NEW.state = 1) EXECUTE FUNCTION stress_log_grant();
    SQL
    @errors = Tempfile.new("steam_queue_stress")
    @workers = []
  end

  teardown do
    @workers.each { |pid| kill(pid) }
    execute "DROP TRIGGER stress_limit ON steam_queue_keys; DROP TRIGGER stress_grant ON steam_queue_jobs"
  end

  test "with threads" do
    stress threads: 5
  end

  test "with fibers" do
    stress fibers: 5
  end

  test "detects slots granted over the limit" do
    execute SteamQueue::Functions::SQL[/CREATE OR REPLACE FUNCTION steam_queue_fill.*?\$\$;/m]
      .tap { |sql| sql.sub!("coalesce(this.limit_override, this.job_limit) - held", '\0 + 1') || flunk }
    assert_raises(Minitest::Assertion) { stress threads: 5 }
  ensure
    SteamQueue::Functions.install
  end

  private
    def stress(**pool)
      4.times { start_worker(**pool) }
      deaths = []
      producers = Array.new(PRODUCERS) { Thread.new { produce } }
      killer = Thread.new do
        KILLS.times do
          sleep 0.3
          pid = @workers.delete_at(rand(@workers.size))
          kill(pid)
          deaths << [ pid, execute("SELECT clock_timestamp()::text").getvalue(0, 0) ]
          start_worker(**pool)
        end
      end

      while producers.any?(&:alive?) || killer.alive?
        SteamQueue.set_limit("StressTest::StressJob/#{rand(KEYS)}", [ nil, 0, 1, 2, 4 ].sample)
        sleep 0.01
      end
      (producers + [ killer ]).each(&:join)
      KEYS.times { |key| SteamQueue.set_limit("StressTest::StressJob/#{key}", nil) }
      wait_until(60) { Job.where.not(state: :failed).none? }

      deaths.each { |pid, at| Run.where(pid: pid).update_all([ "ended_at = least(ended_at, ?::timestamptz)", at ]) }
      assert_equal PRODUCERS * TRANSACTIONS * 3, Run.distinct.count(:job_id)
      assert_equal 0, Job.count
      executions = SteamQueue::ExecutionRecord.group(:job_id, :outcome).count
      assert_equal [ 1 ] * (PRODUCERS * TRANSACTIONS * 3), executions.select { |(_, outcome), _| outcome == "succeeded" }.values
      recorded = executions.each_with_object(Hash.new(0)) { |((id, _), count), total| total[id] += count }
      assert_empty Run.group(:job_id).count.select { |id, runs| runs > recorded[id] }
      assert_empty File.read(@errors.path)
      assert_equal 0, starts_over_limit
    end

    def produce
      TRANSACTIONS.times do
        ActiveRecord::Base.transaction do
          3.times do
            StressJob.perform_later(rand(KEYS), rand(1..4))
            sleep rand * 0.002
          end
        end
      end
    end

    def start_worker(**pool)
      @workers << fork do
        ActiveJob::Base.logger = Logger.new(@errors.path, level: :error)
        SteamQueue::Worker.new(polling_interval: 0.02, heartbeat_interval: 0.2, alive_threshold: 2, max_crashes: 1000, **pool).run
      ensure
        exit!
      end
    end

    def kill(pid)
      Process.kill(:KILL, pid)
      Process.wait(pid)
    end

    # When a job starts, the last of the running ones to get its slot got it with the limit of that moment,
    # and all of them held theirs by then.
    def starts_over_limit
      execute(<<~SQL).getvalue(0, 0).to_i
        SELECT count(*) FROM (
          SELECT r.id, r.key, count(*) AS running, max(g.at) AS granted_at
          FROM stress_runs r
          JOIN stress_runs o ON o.key = r.key AND o.started_at <= r.started_at AND coalesce(o.ended_at, 'infinity') > r.started_at
          JOIN stress_grants g ON g.job_id = o.job_id
          GROUP BY r.id, r.key
        ) starts
        WHERE running > (SELECT value FROM stress_limits l WHERE l.key = starts.key AND l.at <= granted_at ORDER BY at DESC, id DESC LIMIT 1)
      SQL
    end

    def execute(sql)
      ActiveRecord::Base.with_connection { |connection| connection.execute(sql) }
    end
end
