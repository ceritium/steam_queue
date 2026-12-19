# Measures a queue that already has many jobs waiting, for SYSTEM:
#
#   SYSTEM=steam_queue BACKLOG=1000000 DATABASE_URL=... bundle exec ruby benchmark/backlog.rb
#
# SECONDS (60) to run, PAYLOAD (0) bytes of arguments, LONG_TRANSACTION=1 keeps a snapshot open, so that nothing can be
# vacuumed, and KEYS=100 makes the jobs wait for a slot of one of that many keys (only for Steam Queue).
require_relative "support"

BACKLOG = Integer(ENV.fetch("BACKLOG", 1_000_000))
DURATION = Integer(ENV.fetch("SECONDS", 60))
KEYS = ENV["KEYS"]&.to_i

def copy(table, changes = {}, from: "generate_series(1, #{BACKLOG}) i")
  columns = connection.columns(table).map(&:name) - [ "id" ]
  values = columns.map { |column| changes.fetch(column, "t.#{column}") }
  connection.execute("INSERT INTO #{table} (#{columns.join(", ")}) SELECT #{values.join(", ")} FROM #{table} t, #{from}")
end

# Copies in SQL a job enqueued by the queue itself
def fill
  PayloadJob.perform_later(SecureRandom.hex(Integer(ENV.fetch("PAYLOAD", 0)) / 2))
  case QUEUE
  when "steam_queue"
    copy "steam_queue_jobs", KEYS ? { "key" => "'key-' || i % #{KEYS}", "key_limit" => "1", "state" => "2" } : {}
    connection.execute("DELETE FROM steam_queue_jobs WHERE id = 1")
    KEYS&.times { |i| connection.execute("INSERT INTO steam_queue_keys (key, job_limit, recount) VALUES ('key-#{i}', 1, true)") }
    SteamQueue::ProcessRecord.reap(60)
  when "solid_queue"
    copy "solid_queue_jobs"
    copy "solid_queue_ready_executions", { "job_id" => "j.id" }, from: "solid_queue_jobs j WHERE j.id > 1"
  when "good_job"
    copy "good_jobs"
  end
end

def sizes
  connection.select_rows(<<~SQL).to_h { |name, total, dead| [ name, { mb: total.to_i, dead: dead.to_i } ] }
    SELECT relname, pg_total_relation_size(relid) / 1048576, n_dead_tup FROM pg_stat_user_tables
    WHERE pg_total_relation_size(relid) > 1048576 ORDER BY 2 DESC
  SQL
end

def value(sql) = connection.select_value(sql)

create_schema
fill
connection.execute("VACUUM ANALYZE")
connection.execute("CHECKPOINT")

if ENV["LONG_TRANSACTION"]
  blocker = PG.connect(ENV["DATABASE_URL"])
  blocker.exec("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class")
end

before = sizes
result = with_worker(processes: 4) do
  sleep 0.01 until File.size(MARKS_PATH).positive?
  lsn, started, previous = value("SELECT pg_current_wal_lsn()"), now, File.size(MARKS_PATH)
  first = previous
  # Jobs per second in each sixth of the time, to see if it gets worse
  rates = 6.times.map do |i|
    sleep started + DURATION * (i + 1) / 6.0 - now
    done = File.size(MARKS_PATH)
    ((done - previous) * 6.0 / DURATION).round.tap { previous = done }
  end
  wal = value("SELECT pg_current_wal_lsn() - '#{lsn}'::pg_lsn").to_f
  { rates: rates, rate: ((previous - first) / DURATION.to_f).round, wal_bytes_per_job: (wal / (previous - first)).round }
end
blocker&.close
puts JSON.generate(system: SYSTEM, backlog: BACKLOG, **result, before: before, after: sizes)
