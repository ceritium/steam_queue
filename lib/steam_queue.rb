require "active_job"
require "active_record"
require "steam_queue/version"
require "steam_queue/concurrency"
require "active_job/queue_adapters/steam_queue_adapter"

module SteamQueue
  # Autoloaded so that requiring the gem doesn't load Active Record before the app configures it
  autoload :Functions, "steam_queue/functions"
  autoload :Job, "steam_queue/job"
  autoload :ProcessRecord, "steam_queue/process_record"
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
end
