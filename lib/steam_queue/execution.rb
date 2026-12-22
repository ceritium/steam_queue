module SteamQueue
  # A job being run by a worker
  class Execution
    # Whether the job left a transaction open
    attr_accessor :left_open
    attr_reader :id, :error
    # The row of the retry of this job. It's inserted when the job finishes, in the same transaction, so there are never two
    # copies of it. Nor if it's retried twice: the last one counts.
    attr_accessor :retry_row
    # Once it's deserialized
    attr_accessor :job

    def self.current
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution]
    end

    def initialize(id, payload, interruption = nil)
      @id = id
      # Not ActiveSupport::JSON, which can turn the strings that look like dates into times
      @data = JSON.parse(payload)
      @interruption = interruption
      @outcome = :succeeded
    end

    # Whether it's the job being run, or a copy
    def running?(active_job) = !@ended && active_job.job_id == @data["job_id"]

    # For the errors that Active Job handles, which don't reach the worker
    def handled(outcome, active_job, error)
      @outcome = outcome
      @error = error if error
      @retried = active_job if outcome == :retried
    end

    def perform
      @fiber, @started_at = Fiber.current, now
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = self
      ActiveJob::Base.execute(@data.merge("provider_job_id" => id))
      raise error || ActiveJob::EnqueueError.new("The retry of the job was aborted, or rolled back") if @retried && !retry_enqueued?
    ensure
      @ended = true
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = nil
    end

    def outcome = retry_row ? :retried : @outcome

    # Only once, if the job has been running for longer than its class allows. Called from another thread.
    def overrun
      return if @overrun || @ended || !job.is_a?(Overrun) || !limit = job.class.overrun_limit

      running_for = now - @started_at
      return if running_for < limit

      backtrace = @fiber.backtrace
      # It could be the one of the next job
      return if @ended

      @overrun = Overrun::StillRunning.new(job, running_for.round(1), @data["steam_queue_limit"]&.first, backtrace)
    end

    # The error of the previous execution, if it was cut off
    def interruption
      case ExecutionRecord.outcomes.key(@interruption)
      when "crashed" then WorkerDied.new
      when "interrupted" then WorkerStopped.new
      end
    end

    private
      # A callback can abort it, and with enqueue_after_transaction_commit = true its transaction can be rolled back
      def retry_enqueued?
        retry_row || (@retried.successfully_enqueued? && !@retried.queue_adapter.is_a?(ActiveJob::QueueAdapters::SteamQueueAdapter))
      end

      def now = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
  end
end
