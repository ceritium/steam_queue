module SteamQueue
  # A job being run by a worker
  class Execution
    # Raised inside a job that was given to another worker. Not a StandardError, so that the job doesn't rescue it.
    class Lost < Exception; end

    # Whether the job left a transaction open
    attr_accessor :left_open
    attr_reader :id, :process_id, :batch_id, :batch_callback, :outcome, :error
    # The row of the retry of this job. It's inserted when the job finishes, in the same transaction, so there are never two
    # copies of it. Nor if it's retried twice: the last one counts.
    attr_accessor :retry_row

    def self.current
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution]
    end

    def initialize(id, process_id, payload, batch_id = nil, batch_callback = false, interruption = nil)
      @id = id
      @process_id = process_id
      # Not ActiveSupport::JSON, which can turn the strings that look like dates into times
      @data = JSON.parse(payload)
      @batch_id = batch_id
      @batch_callback = batch_callback
      @interruption = interruption
      @outcome = :succeeded
    end

    # Called by each job that is loaded. Returns nil if it isn't the one being run, or a copy.
    def attach(active_job)
      return unless active_job.job_id == @data["job_id"]

      @active_job ||= active_job
      self
    end

    # For the errors that Active Job handles, which don't reach the worker
    def handled(outcome, error)
      # A retry that was aborted
      return if @outcome == :failed

      @outcome, @error = outcome, error
    end

    def perform
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = self
      ActiveJob::Base.execute(@data.merge("provider_job_id" => id))
      raise ActiveJob::EnqueueError, "Its retry was rolled back with the transaction that enqueued it" if retry_lost?
    ensure
      @ended = true
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = nil
    end

    def ended? = @ended

    # The error of the previous execution, if it was cut off
    def interruption
      case ExecutionRecord.outcomes.key(@interruption)
      when "crashed" then WorkerDied.new
      when "interrupted" then WorkerStopped.new
      end
    end

    # Saves the progress of a continuable job, in case its worker dies
    def checkpoint(active_job)
      # Active Record rolls the transactions of a thread that is being killed back, without an error
      lost!("The thread of job #{id} was killed") if Pool.killed?

      data = @data.merge("continuation" => active_job.continuation.to_h, "resumptions" => active_job.resumptions)
      updated = Job.writing do
        # See steam_queue_finish for the "+ 0"
        Job.where(id: id, process_id: process_id).where("state + 0 = ?", Job.states[:running]).update_all(payload: data)
      end
      lost!("Job #{id} was given to another worker") if updated.zero?
    end

    private
      # Async stops the whole worker if a child task of the job raises anything but a StandardError
      def lost!(message)
        raise Execution.current == self ? Lost : ActiveJob::Continuation::CheckpointError, message
      end

      # With enqueue_after_transaction_commit = true. The job would be deleted as retried.
      def retry_lost?
        outcome.in?(%i[ retried interrupted ]) && retry_row.nil? && @active_job.queue_adapter.is_a?(ActiveJob::QueueAdapters::SteamQueueAdapter)
      end
  end
end
