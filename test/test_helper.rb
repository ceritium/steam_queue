require "minitest/autorun"
require "logger"
require "erb"
require "timeout"
require "rails"
require "steam_queue"

ActiveSupport::IsolatedExecutionState.isolation_level = :fiber
ActiveRecord::Base.establish_connection(url: ENV.fetch("DATABASE_URL", "postgresql:///steam_queue_test"), max_connections: 15)
ActiveRecord::Migration.verbose = false
ActiveJob::Base.logger = Logger.new(ENV["LOG"] ? $stdout : nil)
ActiveJob::Base.queue_adapter = :steam_queue
# What the railtie does, after the gems are loaded
ActiveJob::Base.include ActiveJob::EnqueueAfterTransactionCommit
require "active_record/railties/job_checkpoints"
ActiveSupport.on_load(:active_job_continuable) { prepend ActiveRecord::Railties::JobCheckpoints }

ActiveRecord::Base.with_connection do |connection|
  connection.execute("SET client_min_messages = warning; DROP SCHEMA public CASCADE; CREATE SCHEMA public")
end
MIGRATIONS = Dir[File.expand_path("../lib/generators/steam_queue/migrations/*.tt", __dir__)].sort.map do |template|
  eval(ERB.new(File.read(template)).result) # rubocop:disable Security/Eval
  File.basename(template, ".rb.tt").sub(/\A\d+_/, "").camelize.constantize
end
MIGRATIONS.each { |migration| migration.new.migrate(:up) }
ActiveRecord::Base.with_connection do |connection|
  connection.create_table(:events) do |t|
    t.string :name
    t.timestamptz :created_at, default: -> { "clock_timestamp()" }
  end
end

class Event < ActiveRecord::Base
  def self.names = order(:id).pluck(:name)
end

class ApplicationJob < ActiveJob::Base
  include SteamQueue::Concurrency
end

class RecordJob < ApplicationJob
  def perform(name) = Event.create!(name: name)
end

class RepeatableJob < RecordJob
  retry_on SteamQueue::Interrupted, wait: 0, attempts: :unlimited
end

class LimitedJob < ApplicationJob
  limits_concurrency key: ->(key, *) { key }, to: ->(_key, limit = 1) { limit }

  def perform(key, _limit = 1) = Event.create!(name: key.to_s)
end

class SteamQueue::TestCase < ActiveSupport::TestCase
  Job = SteamQueue::Job

  setup do
    ActiveRecord::Base.with_connection do |connection|
      # The last queries of the workers that a test killed would deadlock with TRUNCATE
      wait_until { connection.select_value("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'").zero? }
      connection.execute("TRUNCATE steam_queue_jobs, steam_queue_keys, steam_queue_processes, steam_queue_recurring, steam_queue_batches, steam_queue_executions, events RESTART IDENTITY")
    end
  end

  def states = Job.order(:id).pluck(:state)

  def stub(object, name, replacement)
    original = object.method(name) if object.singleton_methods(false).include?(name)
    object.singleton_class.silence_redefinition_of_method(name) if object.respond_to?(name)
    object.define_singleton_method(name, &replacement)
    yield
  ensure
    object.singleton_class.remove_method(name)
    object.define_singleton_method(name, original) if original
  end

  def wait_until(timeout = 10)
    Timeout.timeout(timeout) { sleep 0.01 until yield }
  end

  def with_worker(**options)
    worker = SteamQueue::Worker.new(polling_interval: 0.02, **options)
    thread = Thread.new { worker.run }
    thread.report_on_exception = false
    yield worker
  ensure
    worker.stop
    thread.join
  end

  def drain(**options)
    pending = Job.where.not(state: :failed)
    # Settling a batch can enqueue more jobs
    with_worker(**options) { wait_until { pending.none? && SteamQueue::Batch.unsettled.none? && pending.none? } }
  end
end
