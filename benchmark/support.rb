# Helpers to create the schema of SYSTEM, enqueue jobs and run workers
require "json"
require "tempfile"
# In a constant because the file is deleted when the object is garbage collected
MARKS_FILE = Tempfile.new("marks")
ENV["MARKS"] = MARKS_FILE.path
require_relative "config/environment"

MARKS_PATH = MARKS_FILE.path

def connection = ActiveRecord::Base.connection

def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

def create_schema
  connection.execute("SET client_min_messages = warning; DROP SCHEMA public CASCADE; CREATE SCHEMA public")
  ActiveRecord::Migration.verbose = false
  root = Gem.loaded_specs.fetch(QUEUE).full_gem_path
  case QUEUE
  when "steam_queue"
    Dir["#{root}/lib/generators/steam_queue/migrations/*.tt"].sort.each { |path| migrate path, File.basename(path, ".rb.tt").sub(/\A\d+_/, "").camelize }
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
