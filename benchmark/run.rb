# Compares Steam Queue with Solid Queue and GoodJob. Wipes the databases benchmark_<system>.
#
#   PGHOST=... BUNDLE_GEMFILE=benchmark/Gemfile bundle exec ruby benchmark/run.rb
#
# REPETITIONS (3), SCALE (1) multiplies the number of jobs, ONLY filters scenarios by name,
# SYSTEMS chooses them. HISTORY=0 makes them delete the jobs that ran.
# PAUSE seconds between runs, for laptops that throttle when they get hot.
require "json"
require "open3"

SYSTEMS = ENV.fetch("SYSTEMS", "steam_queue steam_queue_listen solid_queue good_job good_job_skiplocked").split
repetitions = Integer(ENV.fetch("REPETITIONS", 3))

SYSTEMS.each { |system| system("createdb", "benchmark_#{system}", err: File::NULL) }

results = Hash.new { |hash, key| hash[key] = [] }
repetitions.times do |repetition|
  SYSTEMS.rotate(repetition).each do |system|
    sleep Integer(ENV.fetch("PAUSE", 0))
    env = { "SYSTEM" => system, "DATABASE_URL" => "postgresql:///benchmark_#{system}", "RAILS_ENV" => "production", "SECRET_KEY_BASE" => "x" * 40 }
    output, error, status = Open3.capture3(env, RbConfig.ruby, "#{__dir__}/scenarios.rb", chdir: __dir__)
    warn "#{repetition + 1}/#{repetitions} #{system}: #{status.success? ? "ok" : error.lines.first(8).join}"
    JSON.parse(output.lines.last).each { |scenario, result| results[[ scenario, system ]] << result if result } if status.success?
  end
end

median = ->(values) { values.sort[values.size / 2] }
format_results = lambda do |runs|
  next "—" if runs.empty?
  next "#{median[runs.map { |run| run["p50"] }].round(1)} / #{median[runs.map { |run| run["p95"] }].round(1)} ms" if runs.first.key?("p50")

  rates = runs.map { |run| run["rate"] }
  "#{median[rates].round} (#{rates.min.round}–#{rates.max.round})#{" *" if runs.any? { |run| run["finished"] == false }}"
end

puts "| | #{SYSTEMS.join(" | ")} |", "|---|#{"---:|" * SYSTEMS.size}"
results.keys.map(&:first).uniq.each do |scenario|
  puts "| #{scenario} | #{SYSTEMS.map { |system| format_results[results[[ scenario, system ]]] }.join(" | ")} |"
end
puts "", "Jobs per second: median (min–max). Latency: p50 / p95. * stopped after 30 s."
