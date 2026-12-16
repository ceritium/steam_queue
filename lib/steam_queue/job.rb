module SteamQueue
  class Job < ActiveRecord::Base
    self.table_name = "steam_queue_jobs"

    # Also hardcoded in functions.sql
    enum :state, { arriving: 0, ready: 1, blocked: 2, running: 3, failed: 4, scheduled: 5 }

    # Deleting a job that holds a slot would leave the jobs blocked behind it waiting
    before_destroy { throw :abort if lock!.running? || (ready? && key) }

    class << self
      # Only inserts: taking a lock on the key here would hold it until the caller's transaction ends.
      def enqueue_all(active_jobs)
        return 0 if active_jobs.empty?

        ids = insert_all!(active_jobs.map { |job| attributes_for(job) }, returning: %w[ active_job_id id ]).rows.to_h
        active_jobs.each do |job|
          job.provider_job_id = ids.fetch(job.job_id)
          job.successfully_enqueued = true
        end
        active_jobs.size
      end

      def admit(batch_size)
        Functions.call("steam_queue_admit(?)", batch_size)
      end

      def claim(process_id, queues, limit)
        sql = sanitize_sql([ "SELECT * FROM steam_queue_claim(?, ARRAY[?]::text[], ?)", process_id, queues, limit ])
        with_connection { |connection| connection.select_rows(sql, "SteamQueue Claim") }
      end

      # False if the job no longer belongs to the process
      def finish(id, process_id, error = nil)
        Functions.call("steam_queue_finish(?, ?, ?::text)", id, process_id, error)
      end

      private
        def attributes_for(active_job)
          data = active_job.serialize
          key, limit = data["steam_queue_limit"]
          scheduled_at = active_job.scheduled_at if active_job.scheduled_at&.future?

          {
            active_job_id: active_job.job_id, queue: active_job.queue_name || "default", priority: active_job.priority || 0,
            key: key, key_limit: limit, run_at: scheduled_at, payload: data, state: initial_state(key, scheduled_at)
          }
        end

        def initial_state(key, scheduled_at = nil)
          if scheduled_at then :scheduled
          elsif key then :arriving
          else :ready
          end
        end
    end

    # Puts a failed job back in the queue
    def retry!
      with_lock do
        raise ArgumentError, "Job #{id} is #{state}, not failed" unless failed?

        update!(state: self.class.send(:initial_state, key), error: nil, crashes: 0)
      end
    end
  end
end
