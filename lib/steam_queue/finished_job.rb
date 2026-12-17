module SteamQueue
  # The history, if SteamQueue.keep_finished_jobs_for is set
  class FinishedJob < ActiveRecord::Base
    self.table_name = "steam_queue_finished_jobs"

    BATCH_SIZE = 5000

    class << self
      # For up to a second, as the worker that does it isn't claiming jobs. Deletes far faster than jobs finish.
      def clear(finished_before, batch_size: BATCH_SIZE)
        deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + 1
        old = where(finished_at: ...finished_before).order(:finished_at).limit(batch_size).lock("FOR UPDATE SKIP LOCKED")
        nil while where(id: old.select(:id)).delete_all == batch_size && ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) < deadline
      end
    end

    def job_class = payload["job_class"]

    # Each retry is enqueued as another job with the same active_job_id
    def attempt = payload["executions"] + 1

    def duration = finished_at - started_at
  end
end
