require "active_job"
require "active_record"
require "active_support/core_ext/integer/time"
require "steam_queue/version"
require "steam_queue/concurrency"
require "steam_queue/active_job_extensions"
require "steam_queue/reconnection"
require "active_job/queue_adapters/steam_queue_adapter"

module SteamQueue
  # Autoloaded so that requiring the gem doesn't load Active Record before the app configures it
  autoload :Record, "steam_queue/record"
  autoload :Functions, "steam_queue/functions"
  autoload :Job, "steam_queue/job"
  autoload :Batch, "steam_queue/batch"
  autoload :Execution, "steam_queue/execution"
  autoload :ExecutionRecord, "steam_queue/execution_record"
  autoload :ProcessRecord, "steam_queue/process_record"
  autoload :Listener, "steam_queue/listener"
  autoload :Notifier, "steam_queue/notifier"
  %i[ Interrupted WorkerStopped WorkerDied ].each { |name| autoload name, "steam_queue/interrupted" }
  autoload :OpenTransactions, "steam_queue/open_transactions"
  autoload :Pool, "steam_queue/pool"
  autoload :ThreadPool, "steam_queue/thread_pool"
  autoload :FiberPool, "steam_queue/fiber_pool"
  autoload :Queues, "steam_queue/queues"
  autoload :Recurring, "steam_queue/recurring"
  autoload :Configuration, "steam_queue/configuration"
  autoload :Supervisor, "steam_queue/supervisor"
  autoload :Worker, "steam_queue/worker"
  autoload :CLI, "steam_queue/cli"

  # What the code of the app can raise by mistake, e.g. a method that isn't implemented. A worker goes on after any of them.
  ERRORS = [ StandardError, ScriptError, SystemStackError ]

  class << self
    attr_accessor :stopping

    # Whether enqueueing notifies idle workers, instead of having them wait for their next poll
    attr_accessor :listen_notify

    # How long the record of each execution is kept, in SteamQueue::ExecutionRecord. Nil doesn't record them.
    attr_accessor :keep_executions_for

    # Whether that record includes the arguments of the jobs enqueued from now on, unless their class has log_arguments = false
    attr_accessor :record_arguments

    # How long finished batches are kept, unless they still have jobs. Nil keeps them forever.
    attr_accessor :keep_batches_for

    # Called with the error and the SteamQueue::Job when a job fails, once it's committed. By default it goes to Rails.error.
    attr_accessor :on_failure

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

    # For the column of the jobs. PostgreSQL rejects invalid UTF-8 and null bytes.
    def describe(error)
      message = begin
        error.message.to_s
      rescue => failure
        "its message can't be read: #{failure.class}"
      end
      [ "#{error.class}: ".b, message.b, "\n".b, Array(error.backtrace).join("\n").b ].join.force_encoding("UTF-8").scrub.delete("\0")
    end

    def failed(id, error)
      # It may have been deleted already
      job = Job.find_by(id: id) or return
      on_failure&.call(error, job)
    rescue Exception => failure
      report(failure)
      report(error)
    end

    def warn(message)
      ActiveJob::Base.logger&.warn { "[SteamQueue] #{message}" }
    end

    def report(error)
      ActiveJob::Base.logger&.error { "[SteamQueue] #{error.class}: #{error.message}" }
      ActiveSupport.error_reporter&.report(error, handled: true, source: "steam_queue")
    rescue => failure
      # Neither a logger nor an error with a broken message can stop a worker
      Kernel.warn "[SteamQueue] #{failure.class} reporting #{error.class}"
    end
  end

  self.keep_executions_for = 1.day
  self.record_arguments = true
  self.keep_batches_for = 1.day
  # Rails.error ignores the errors that it already has, which are most
  self.on_failure = ->(error, job) do
    ActiveSupport.error_reporter&.report(error, handled: false, source: "steam_queue", context: { job_id: job.id, job_class: job.job_class })
  end
end
