# Runs every scenario once for SYSTEM and prints the results as JSON. Use run.rb.
require "json"
require "tempfile"
marks = Tempfile.new("marks")
ENV["MARKS"] = marks.path
require_relative "config/environment"

TIMEOUT = 30
MARKS_PATH = marks.path

def connection = ActiveRecord::Base.connection

def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

def create_schema
  connection.execute("SET client_min_messages = warning; DROP SCHEMA public CASCADE; CREATE SCHEMA public")
  ActiveRecord::Migration.verbose = false
  root = Gem.loaded_specs.fetch(QUEUE).full_gem_path
  case QUEUE
  when "steam_queue" then migrate "#{root}/lib/generators/steam_queue/install/templates/create_steam_queue_tables.rb.tt", "CreateSteamQueueTables"
  when "good_job" then migrate "#{root}/lib/generators/good_job/templates/install/migrations/create_good_jobs.rb.erb", "CreateGoodJobs"
  when "solid_queue" then silence_stream { load "#{root}/lib/generators/solid_queue/install/templates/db/queue_schema.rb" }
  end
end

def silence_stream
  original, $stdout = $stdout, StringIO.new
  yield
ensure
  $stdout = original
end

def migrate(template, name)
  context = Object.new
  def context.migration_version = "[#{ActiveRecord::Migration.current_version}]"
  eval(ERB.new(File.read(template), trim_mode: "-").result(context.instance_eval { binding }), TOPLEVEL_BINDING)
  name.constantize.new.migrate(:up)
end

def reset
  tables = connection.tables - %w[ schema_migrations ar_internal_metadata ]
  connection.execute("TRUNCATE #{tables.join(", ")} CASCADE")
  File.truncate(MARKS_PATH, 0)
end

def enqueue(jobs) = jobs.each_slice(1000) { |slice| ActiveJob.perform_all_later(slice) }

def arguments(processes, threads, fibers)
  pool = fibers ? { "fibers" => fibers } : { "threads" => threads }
  file = "#{Dir.tmpdir}/benchmark-#{SYSTEM}.yml"
  case QUEUE
  when "steam_queue"
    File.write(file, { "workers" => [ { "processes" => processes, **pool } ] }.to_yaml)
    [ "--config", file ]
  when "solid_queue"
    workers = [ { "queues" => "*", "polling_interval" => 0.1, "processes" => processes, **pool } ]
    File.write(file, { "production" => { "dispatchers" => [ { "polling_interval" => 1, "batch_size" => 500 } ], "workers" => workers } }.to_yaml)
    [ "start", "--config_file", file, "--skip-recurring" ]
  when "good_job"
    [ "start", "--threads=#{threads}", "--subprocesses=#{processes == 1 ? 0 : processes}", "--shutdown-timeout=5" ]
  end
end

def with_worker(processes: 1, threads: 5, fibers: nil)
  env = { "FIBERS" => fibers && "1" }
  pid = spawn(env, RbConfig.ruby, "#{__dir__}/worker.rb", *arguments(processes, threads, fibers), pgroup: true, out: File::NULL, err: "#{Dir.tmpdir}/benchmark-#{SYSTEM}.err")
  yield
ensure
  Process.kill(:TERM, pid)
  begin
    Timeout.timeout(15) { Process.wait(pid) }
  rescue Timeout::Error
    Process.kill(:KILL, -pid)
    Process.wait(pid)
  end
end

# Jobs per second from the first one to the last, so booting doesn't count
def throughput(jobs, **worker)
  reset
  enqueue(jobs)
  connection.execute("VACUUM ANALYZE")
  connection.execute("CHECKPOINT")

  with_worker(**worker) do
    boot = now
    until (first = File.size(MARKS_PATH)).positive?
      raise "#{SYSTEM} didn't run any job" if now - boot > 30
      sleep 0.002
    end
    started = now
    sleep 0.002 until (done = File.size(MARKS_PATH)) >= jobs.size || now - started > TIMEOUT
    raise "#{SYSTEM} ran #{done} jobs out of #{jobs.size}" if done > jobs.size
    { rate: (done - first) / (now - started), finished: done == jobs.size }
  end
end

def rate(count)
  reset
  started = now
  yield
  { rate: count / (now - started) }
end

def latency(count)
  reset
  random = Random.new(1)
  with_worker do
    LatencyJob.perform_later(Time.now.to_f)
    sleep 0.05 until File.size(MARKS_PATH).positive?
    sleep 2
    File.truncate(MARKS_PATH, 0)
    count.times do
      LatencyJob.perform_later(Time.now.to_f)
      sleep random.rand(0.02..0.06)
    end
    sleep 1
  end
  values = File.readlines(MARKS_PATH).map(&:to_f).sort
  raise "#{SYSTEM} ran #{values.size} jobs out of #{count}" if values.size != count
  { p50: values[count / 2] * 1000, p95: values[count * 95 / 100] * 1000 }
end

create_schema
# Warm up
500.times { |i| i.even? ? NoopJob.perform_later : KeyedJob.perform_later(i) }
enqueue(Array.new(2000) { NoopJob.new })
scale = Float(ENV.fetch("SCALE", 1))
n = ->(count) { (count * scale).to_i }

results = {
  "enqueue one by one" => -> { rate(n[3000]) { n[3000].times { NoopJob.perform_later } } },
  "enqueue one by one, with a key" => -> { rate(n[3000]) { n[3000].times { |i| KeyedJob.perform_later(i % 100) } } },
  "enqueue in batches of 1000" => -> { rate(n[20_000]) { enqueue(Array.new(n[20_000]) { NoopJob.new }) } },
  "run, 1 process x 5 threads" => -> { throughput(Array.new(n[10_000]) { NoopJob.new }) },
  "run, 4 processes x 5 threads" => -> { throughput(Array.new(n[20_000]) { NoopJob.new }, processes: 4) },
  "run 50 ms IO jobs, 100 fibers" => -> { throughput(Array.new(n[5000]) { IoJob.new }, fibers: 100) unless QUEUE == "good_job" },
  "run, limit 1 on each of 100 keys, 4 x 5" => -> { throughput(Array.new(n[5000]) { |i| KeyedJob.new(i % 100) }, processes: 4) },
  "run, limit 1 on a single key, 4 x 5" => -> { throughput(Array.new(n[1000]) { KeyedJob.new(1) }, processes: 4) },
  "latency, idle worker" => -> { latency(n[200]) }
}
results.select! { |name, _| name.include?(ENV["ONLY"]) } if ENV["ONLY"]
puts JSON.generate(results.transform_values(&:call))
