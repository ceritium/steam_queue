require "active_job"
require "active_record"
require "active_support/core_ext/integer/time"
require "steam_queue/version"
require "steam_queue/concurrency"
require "steam_queue/active_job_extensions"
require "active_job/queue_adapters/steam_queue_adapter"

module SteamQueue
  # Autoloaded so that requiring the gem doesn't load Active Record before the app configures it
  autoload :Functions, "steam_queue/functions"
  autoload :Job, "steam_queue/job"
  autoload :Batch, "steam_queue/batch"
  autoload :Execution, "steam_queue/execution"
  autoload :ExecutionRecord, "steam_queue/execution_record"
  autoload :ProcessRecord, "steam_queue/process_record"
  autoload :Listener, "steam_queue/listener"
  autoload :Notifier, "steam_queue/notifier"
  autoload :Pool, "steam_queue/pool"
  autoload :ThreadPool, "steam_queue/thread_pool"
  autoload :FiberPool, "steam_queue/fiber_pool"
  autoload :Recurring, "steam_queue/recurring"
  autoload :Configuration, "steam_queue/configuration"
  autoload :Supervisor, "steam_queue/supervisor"
  autoload :Worker, "steam_queue/worker"
  autoload :CLI, "steam_queue/cli"

  class << self
    attr_accessor :stopping

    # Whether enqueueing notifies idle workers, instead of having them wait for their next poll
    attr_accessor :listen_notify

    # How long the record of each execution is kept, in SteamQueue::ExecutionRecord. Nil doesn't record them.
    attr_accessor :keep_executions_for

    # How long finished batches are kept, unless they still have jobs
    attr_accessor :keep_batches_for

    # Overrides the limit its jobs give to a key; 0 pauses it and nil removes the override.
    # Holds the key's lock until commit, so avoid calling it inside a long transaction.
    def set_limit(key, limit)
      Concurrency.validate_limit!(limit) unless limit.nil?
      Functions.ensure!
      Functions.call("steam_queue_set_limit(?::text, ?::int)::text", key, limit)
      nil
    end

    # Polling would fill the development log
    def silence(&)
      logger = ActiveRecord::Base.logger
      logger.respond_to?(:silence) ? logger.silence(&) : yield
    end

    def report(error)
      ActiveJob::Base.logger&.error { "[SteamQueue] #{error.class}: #{error.message}" }
      ActiveSupport.error_reporter&.report(error, handled: true, source: "steam_queue")
    end
  end

  self.keep_executions_for = 1.day
  self.keep_batches_for = 1.day
end
