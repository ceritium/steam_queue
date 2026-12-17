module SteamQueue
  # A job being run by a worker
  class Execution
    # Raised inside a job that was given to another worker. Not a StandardError, so that the job doesn't rescue it.
    class Lost < Exception; end

    # Whether the job left a transaction open
    attr_accessor :left_open
    # Whether a continuation is resumed, instead of retried as the job says
    attr_writer :resumed
    attr_reader :id, :process_id, :batch_id, :batch_callback, :outcome, :error
    # The row of the retry of this job. It's inserted when the job finishes, in the same transaction, so there are never two
    # copies of it. Nor if it's retried twice: the last one counts.
    attr_accessor :retry_row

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
      @saved = @data["continuation"]
      @outcome = :succeeded
    end

    # For the errors that Active Job handles, which don't reach the worker
    def handled(outcome, error)
      # A retry that was aborted
      return if @outcome == :failed

      @outcome, @error = outcome, error
    end

    # Those of a continuation that kills each worker that resumes it, which fails at the third one
    def crashes
      @resumed && interruption.is_a?(WorkerDied) ? Job.where(id: id).pick(:crashes).to_i : 0
    end

    def perform
      ActiveSupport::IsolatedExecutionState[:steam_queue_execution] = self
      ActiveJob::Base.execute(@data.merge("provider_job_id" => id))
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

    # Saves the progress of a continuable job, so that another worker can resume it if this one dies
    def checkpoint(active_job, advanced:)
      # Active Record rolls the transactions of a thread that is being killed back, without an error
      raise Lost, "The thread of job #{id} was killed" if Thread.current.status == "aborting"

      progress = active_job.continuation.to_h
      return if progress == @saved

      data = @data.merge("continuation" => progress, "resumptions" => active_job.resumptions)
      updated = Job.writing do
        # See steam_queue_finish for the "+ 0"
        Job.where(id: id, process_id: process_id).where("state + 0 = ?", Job.states[:running]).update_all(payload: data, advanced: advanced)
      end
      raise Lost, "Job #{id} was given to another worker" if updated.zero?

      # The job can change the cursor in place
      @saved = progress.deep_dup
    end
  end
end
