module SteamQueue
  # A job being run by a worker
  class Execution
    # Raised inside a job that was given to another worker. Not a StandardError, so that the job doesn't rescue it.
    class Lost < Exception; end

    PROGRESS_INTERVAL = 5

    # Whether the job left a transaction open
    attr_accessor :left_open
    # Whether a continuation is resumed, instead of retried as the job says
    attr_writer :resumed
    attr_reader :id, :process_id, :batch_id, :batch_callback, :outcome, :error
    # The rows of the retries of this job. They're inserted when it finishes, in the same transaction: if the worker died in
    # between, there would be two copies of the job.
    attr_reader :retries

    def self.current
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution]
    end

    def initialize(id, process_id, payload, batch_id = nil, batch_callback = false, interruption = nil, advanced = false)
      @id = id
      @process_id = process_id
      # Not ActiveSupport::JSON, which can turn the strings that look like dates into times
      @data = JSON.parse(payload)
      @batch_id = batch_id
      @batch_callback = batch_callback
      @interruption = interruption
      @interrupted_after_advancing = advanced
      @initial = @committed = @written = @data["continuation"] || {}
      @written_at = now
      @outcome = :succeeded
      @retries = []
    end

    # For the errors that Active Job handles, which don't reach the worker
    def handled(outcome, error)
      # A retry that was aborted
      return if @outcome == :failed

      @outcome, @error = outcome, error
    end

    # The job was retried in a transaction. If it's rolled back, or its connection is lost, so is the retry.
    def retried_in(transaction)
      @retry_unconfirmed = true
      transaction.after_commit { @retry_unconfirmed = false }
    end

    # Those of a continuation that kills each worker that resumes it, which fails at the third one. A job with a retry_on
    # says itself how many times.
    def crashes
      @resumed && interruption.is_a?(WorkerDied) ? Job.where(id: id).pick(:crashes).to_i : 0
    end

    def perform
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = self
      ActiveJob::Base.execute(@data.merge("provider_job_id" => id))
      fail_without_retry if @retry_unconfirmed && @retries.empty? && @outcome.in?(%i[ retried interrupted ])
    ensure
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = nil
    end

    # The error of the previous execution, if it was cut off
    def interruption
      case ExecutionRecord.outcomes.key(@interruption)
      when "crashed" then WorkerDied.new
      when "interrupted" then WorkerStopped.new
      end
    end

    def interrupted_after_advancing? = @interrupted_after_advancing

    def of?(active_job)
      active_job.job_id == @data["job_id"]
    end

    # Saves the progress of a continuable job, so that it isn't lost if the worker dies.
    # Inside a transaction it's always saved, and so committed together with the job's own changes.
    def checkpoint(active_job)
      # The job can change the cursor in place
      progress = active_job.continuation.to_h.deep_dup
      @rolled_back = false
      return if progress == @written

      transaction = Job.current_transaction
      # The first time too, as a job that is cut off is only resumed if it's known to have advanced
      return unless transaction.open? || @written.equal?(@initial) || completed(progress) != completed(@written) || now - @written_at >= PROGRESS_INTERVAL

      # Before the query, which can be what fails
      transaction.after_rollback { roll_back(@committed) }
      Job.writing { write(progress, active_job.resumptions) }
      @unconfirmed = true
      transaction.after_commit do
        @committed = progress
        @unconfirmed = false
      end
    end

    # What the job has in memory, unless it was rolled back
    def progress_to_resume(data)
      confirm
      @rolled_back ? data.merge("continuation" => @committed) : data
    end

    def advanced?
      confirm
      !@rolled_back || @committed != @initial
    end

    private
      def fail_without_retry
        # The commit whose connection was lost may have been done
        return if Job.where(active_job_id: @data["job_id"]).where.not(id: id).exists?

        @outcome, @error = :failed, ActiveJob::EnqueueError.new("The job was retried in a transaction that was rolled back")
      end

      # If the connection is lost in the commit, only the database knows if it was done
      def confirm
        roll_back(Job.where(id: id).pick(:payload)&.dig("continuation") || {}) if @unconfirmed
      end

      def roll_back(progress)
        @written = @committed = progress
        @rolled_back = true
        @unconfirmed = false
      end

      def write(progress, resumptions)
        data = @data.merge("continuation" => progress, "resumptions" => resumptions)
        # See steam_queue_finish for the "+ 0"
        updated = Job.where(id: id, process_id: process_id).where("state + 0 = ?", Job.states[:running]).update_all(payload: data, advanced: true)
        raise Lost, "Job #{id} was given to another worker" if updated.zero?

        @written = progress
        @written_at = now
      end

      def completed(progress)
        progress.fetch("completed", [])
      end

      def now
        ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      end
  end
end
