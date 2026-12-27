module SteamQueue
  # The record of a past execution of a job, kept for SteamQueue.keep_executions_for.
  # A job has several if it was retried, or if its worker died. While it runs, it's only in SteamQueue::Job.
  class ExecutionRecord < Record
    self.table_name = "steam_queue_executions"

    attribute :created_at, Timestamp.new
    attribute :started_at, Timestamp.new
    attribute :finished_at, Timestamp.new

    BATCH_SIZE = 5000

    # Also hardcoded in functions.sql
    enum :outcome, { succeeded: 0, failed: 1, retried: 2, discarded: 3, crashed: 4, interrupted: 5 }

    class << self
      # For up to a second, as the worker that does it isn't claiming jobs. Deletes far faster than jobs finish.
      def clear(finished_before, batch_size: BATCH_SIZE)
        deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + 1
        old = where(finished_at: ...finished_before).order(:finished_at).limit(batch_size).lock("FOR UPDATE SKIP LOCKED")
        nil while where(id: old.select(:id)).delete_all == batch_size && ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) < deadline
      end
    end

    def job_class = payload["job_class"]

    # Active Job's count, which doesn't include the ones that crashed
    def attempt = payload["executions"] + 1

    # If it crashed, it includes the time it took to notice
    def duration = finished_at - started_at
  end
end
