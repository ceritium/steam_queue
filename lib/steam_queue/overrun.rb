require "active_support/concern"

module SteamQueue
  # Tells when a job has been running for too long, e.g. because it hangs. It doesn't stop it, nor gives its slot to another.
  module Overrun
    extend ActiveSupport::Concern

    # Its backtrace is where the job was
    class StillRunning < StandardError
      # The job, for how many seconds, and the concurrency key that it holds, if any
      attr_reader :job, :running_for, :key

      def initialize(job, running_for, key, backtrace)
        @job, @running_for, @key = job, running_for, key
        super("#{job.class} #{job.provider_job_id} has been running for #{running_for} s#{", holding the key #{key}" if key}")
        set_backtrace(backtrace)
      end
    end

    REPORT = ->(job, overrun) do
      SteamQueue.report(overrun, context: { job_id: job.provider_job_id, job_class: job.class.name })
    end

    # From another thread than the job's
    def self.notify(overrun)
      job = overrun.job
      # As jobs are run, so that the connections it uses are given back
      ActiveJob::Callbacks.run_callbacks(:execute) { job.class.overrun_callback.call(job, overrun) }
    rescue Exception => failure
      SteamQueue.report(failure)
      REPORT.call(job, overrun)
    end

    included do
      class_attribute :overrun_limit, instance_accessor: false
      class_attribute :overrun_callback, instance_accessor: false, default: REPORT
    end

    class_methods do
      # Nil for never
      def overruns_after(limit)
        unless limit.nil? || (limit.is_a?(Numeric) && limit.positive?)
          raise ArgumentError, "overruns_after must be a positive number of seconds or nil, got #{limit.inspect}"
        end

        self.overrun_limit = limit
      end

      # Called with the job and a StillRunning, once per execution. By default it goes to Rails.error.
      def on_overrun(&callback)
        self.overrun_callback = callback || raise(ArgumentError, "on_overrun needs a block")
      end
    end
  end
end
