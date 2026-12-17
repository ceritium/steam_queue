module SteamQueue
  class Job < ActiveRecord::Base
    self.table_name = "steam_queue_jobs"

    # Also hardcoded in functions.sql
    enum :state, { arriving: 0, ready: 1, blocked: 2, running: 3, failed: 4, scheduled: 5 }

    MINIMUM_PRIORITY = -2**31

    # Deleting a job that holds a slot would leave the jobs blocked behind it waiting
    before_destroy { throw :abort if lock!.running? || (ready? && key) }

    class << self
      # Only inserts: taking a lock on the key here would hold it until the caller's transaction ends.
      def enqueue_all(active_jobs, **attributes)
        return 0 if active_jobs.empty?

        rows = active_jobs.map { |job| attributes_for(job, **attributes) }
        ids = insert_all!(rows, returning: %w[ active_job_id id ]).rows.to_h
        active_jobs.each do |job|
          job.provider_job_id = ids.fetch(job.job_id)
          job.successfully_enqueued = true
        end
        notify(rows) if SteamQueue.listen_notify
        active_jobs.size
      end

      # For the jobs that must be committed with the current transaction. #enqueue could defer them until after the commit,
      # and lose them
      def enqueue_now(active_job, **attributes)
        active_job.run_callbacks(:enqueue) { enqueue_all([ active_job ], **attributes) }
      end

      def admit(batch_size)
        Functions.call("steam_queue_admit(?)", batch_size)
      end

      # Only jobs after a [ priority, id ], if given, and those with the ids in granted
      def claim(process_id, queues, limit, after: nil, granted: [])
        after ||= [ MINIMUM_PRIORITY, 0 ]
        sql = sanitize_sql([ "SELECT * FROM steam_queue_claim(?, ARRAY[?]::text[], ?, ?, ?, ARRAY[?]::bigint[])", process_id, queues, limit, *after, granted ])
        with_connection { |connection| connection.select_rows(sql, "SteamQueue Claim") }
      end

      # Nil if the job no longer belongs to the process, and if not the id of the job that got its slot, or 0
      def finish(id, process_id, outcome = :succeeded, error = nil)
        Functions.call("steam_queue_finish(?, ?, ?, ?::text, ?)", id, process_id, ExecutionRecord.outcomes.fetch(outcome), error, !!SteamQueue.keep_executions_for)
      end

      private
        def attributes_for(active_job, batch_id: nil, batch_callback: false)
          retried = Execution.current
          retried = nil unless retried&.of?(active_job)
          data = active_job.serialize
          data = retried.progress_to_resume(data) if retried
          key, limit = data["steam_queue_limit"]
          scheduled_at = active_job.scheduled_at if active_job.scheduled_at&.future?
          batch_id, batch_callback = retried.batch_id, retried.batch_callback if retried
          recorded = SteamQueue.record_arguments && active_job.class.log_arguments?

          {
            active_job_id: active_job.job_id, queue: active_job.queue_name || "default", priority: active_job.priority || 0,
            key: key, key_limit: limit, run_at: scheduled_at, payload: data, state: initial_state(key, scheduled_at),
            recorded_payload: recorded ? nil : data.except("arguments"),
            batch_id: batch_id || (join_open_batch unless retried), batch_callback: batch_callback
          }
        end

        def join_open_batch
          if batch = Batch.open
            batch.size += 1
            batch.id
          end
        end

        def notify(rows)
          queues = rows.reject { |row| row[:state] == :scheduled }.pluck(:queue).uniq
          Notifier.notify(queues) if queues.any?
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

        update!(state: self.class.send(:initial_state, key), error: nil, crashes: 0, process_id: nil)
        Batch.find_by(id: batch_id)&.reopen if batch_id && !batch_callback
      end
    end
  end
end
