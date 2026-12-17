# Runs every scenario once for SYSTEM and prints the results as JSON. Use run.rb.
require_relative "support"

TIMEOUT = 30

def enqueue_batch(jobs)
  options = { on_finish: BatchDoneJob }
  case QUEUE
  when "steam_queue" then SteamQueue::Batch.enqueue(**options) { enqueue(jobs) }
  when "solid_queue" then SolidQueue::Batch.enqueue(**options) { enqueue(jobs) }
  when "good_job" then GoodJob::Batch.enqueue(**options) { enqueue(jobs) }
  end
end

# Jobs per second from the first one to the last, so booting doesn't count.
# With batches, the last job to run is a callback
def throughput(jobs, batches: 0, **worker)
  reset
  batches.zero? ? enqueue(jobs) : jobs.each_slice(jobs.size / batches) { |slice| enqueue_batch(slice) }
  size = jobs.size + batches
  connection.execute("VACUUM ANALYZE")
  connection.execute("CHECKPOINT")

  with_worker(**worker) do
    boot = now
    until (first = File.size(MARKS_PATH)).positive?
      raise "#{SYSTEM} didn't run any job" if now - boot > 30
      sleep 0.002
    end
    started = now
    sleep 0.002 until (done = File.size(MARKS_PATH)) >= size || now - started > TIMEOUT
    raise "#{SYSTEM} ran #{done} jobs out of #{size}" if done > size
    { rate: (done - first) / (now - started), finished: done == size }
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
  "run 10 batches of 1000, 4 x 5" => -> { throughput(Array.new(n[10_000]) { NoopJob.new }, batches: 10, processes: 4) },
  "run 50 ms IO jobs, 100 fibers" => -> { throughput(Array.new(n[5000]) { IoJob.new }, fibers: 100) unless QUEUE == "good_job" },
  "run, limit 1 on each of 100 keys, 4 x 5" => -> { throughput(Array.new(n[5000]) { |i| KeyedJob.new(i % 100) }, processes: 4) },
  "run, limit 1 on a single key, 4 x 5" => -> { throughput(Array.new(n[1000]) { KeyedJob.new(1) }, processes: 4) },
  "latency, idle worker" => -> { latency(n[200]) }
}
results.select! { |name, _| name.include?(ENV["ONLY"]) } if ENV["ONLY"]
puts JSON.generate(results.transform_values(&:call))
