require "rails"
require "active_record/railtie"
require "active_job/railtie"

SYSTEM = ENV.fetch("SYSTEM")
QUEUE = SYSTEM[/\A[a-z]+_[a-z]+/]
require QUEUE

class BenchmarkApp < Rails::Application
  config.load_defaults 8.1
  config.root = File.expand_path("..", __dir__)
  config.eager_load = true
  config.logger = Logger.new(nil)
  config.active_job.queue_adapter = QUEUE.to_sym
  config.active_support.isolation_level = :fiber if ENV["FIBERS"]

  if QUEUE == "steam_queue"
    SteamQueue.listen_notify = SYSTEM.end_with?("listen")
    SteamQueue.keep_finished_jobs_for = 1.day if SYSTEM.end_with?("history")
  end

  # Steam Queue doesn't keep finished jobs, so the others don't either
  config.solid_queue.preserve_finished_jobs = false if QUEUE == "solid_queue"
  if QUEUE == "good_job"
    config.good_job = { preserve_job_records: false, execution_mode: :external, logger: Logger.new(nil) }
    config.good_job[:lock_strategy] = :skiplocked if SYSTEM.end_with?("skiplocked")
  end
end
BenchmarkApp.initialize!

MARKS = File.open(ENV.fetch("MARKS"), "a")

class NoopJob < ActiveJob::Base
  def perform = MARKS.syswrite(".")
end

# GoodJob gives arguments to the callbacks
class BatchDoneJob < ActiveJob::Base
  def perform(*) = MARKS.syswrite(".")
end

class IoJob < ActiveJob::Base
  def perform
    sleep 0.05
    MARKS.syswrite(".")
  end
end

class PayloadJob < ActiveJob::Base
  def perform(_text) = MARKS.syswrite(".")
end

class LatencyJob < ActiveJob::Base
  def perform(enqueued_at) = MARKS.syswrite("#{Time.now.to_f - enqueued_at}\n")
end

class KeyedJob < ActiveJob::Base
  case QUEUE
  when "steam_queue"
    include SteamQueue::Concurrency
    limits_concurrency key: ->(key) { key }
  when "solid_queue"
    limits_concurrency key: ->(key) { key }
  when "good_job"
    include GoodJob::ActiveJobExtensions::Concurrency
    good_job_concurrency_rule label: -> { "key-#{arguments.first}" }, apply_label: true, perform_limit: 1
  end

  def perform(_key) = MARKS.syswrite(".")
end
