module SteamQueue
  class Job < Record
    self.table_name = "steam_queue_jobs"

    attribute :run_at, Timestamp.new

    # Also hardcoded in functions.sql
    enum :state, { arriving: 0, ready: 1, blocked: 2, running: 3, failed: 4, scheduled: 5 }

    MINIMUM_PRIORITY = -2**31

    # Deleting a job that holds a slot would leave the jobs blocked behind it waiting
    before_destroy { throw :abort if lock!.running? || (ready? && key) }

    NOT_INTERRUPTED = { interruption: nil, interrupted_by: nil, crashes: 0, advanced: false }.freeze

    class << self
      # Only inserts: taking a lock on the key here would hold it until the caller's transaction ends.
      def enqueue_all(active_jobs, **attributes)
        return 0 if active_jobs.empty?

        writing { insert(active_jobs, **attributes) }
      end

      # For the jobs that must be committed with the current transaction. #enqueue could defer them until after the commit,
      # and lose them
      def enqueue_now(active_job, **attributes)
        active_job.run_callbacks(:enqueue) { enqueue_all([ active_job ], **attributes) }
      end

      # Nil if another worker was doing it, which may not see the last jobs
      def admit(batch_size)
        Functions.call("steam_queue_admit(?)", batch_size)
      end

      # The next ones after the given key. Returns the last one, or nil if there are no more.
      def sweep_keys(after = "", size = 1000)
        Functions.call("steam_queue_sweep_keys(?, ?)", after, size)
      end

      # From the first queues, and from the next ones if there aren't enough. Those grouped in an array are mixed by priority.
      # If given, after has the [ priority, id ] of the last job claimed from each queue, and the queues without one are
      # skipped. The jobs with the ids in granted are claimed even if they're before it.
      def claim(process_id, queues, limit, after: Hash.new([ MINIMUM_PRIORITY, 0 ]), granted: [])
        ranks = queues.flat_map.with_index { |names, rank| Array(names).map { |name| [ name, rank ] } }
        return [] if ranks.empty?

        names = ranks.map(&:first)
        sql = sanitize_sql([
          "SELECT * FROM steam_queue_claim(?, ARRAY[?]::text[], ARRAY[?]::int[], ?, ARRAY[?]::int[], ARRAY[?]::bigint[], ?::bigint[])",
          process_id, names, ranks.map(&:last), limit, names.map { |name| after[name]&.first }, names.map { |name| after[name]&.last }, "{#{granted.join(",")}}"
        ])
        with_connection { |connection| connection.select_rows(sql, "SteamQueue Claim") }
      end

      # Those with jobs ready
      def queue_names
        with_connection { |connection| connection.uncached { connection.select_values("SELECT * FROM steam_queue_names()", "SteamQueue") } }
      end

      # Nil if the job no longer belongs to the process, and if not the id of the job that got its slot, or 0
      def finish(id, process_id, outcome = :succeeded, error = nil, retries: [])
        if retries.any?
          granted = transaction { finish(id, process_id, outcome, error).tap { |finished| writing { insert_all!(retries) } if finished } }
          notify(retries) if granted && SteamQueue.listen_notify
          return granted
        end

        Functions.call("steam_queue_finish(?, ?, ?, ?::text, ?)", id, process_id, ExecutionRecord.outcomes.fetch(outcome), error, !!SteamQueue.keep_executions_for)
      end

      private
        def insert(active_jobs, **attributes)
          rows = active_jobs.map { |job| attributes_for(job, **attributes) }
          execution = Execution.current
          execution = nil unless active_jobs.one? && execution&.of?(active_jobs.first)
          # Inside a transaction of the job, that one decides
          execution.retried_in(current_transaction) if execution && current_transaction.open?
          if execution && !current_transaction.open?
            # They're inserted later, when the job can't rescue an error anymore
            ActiveSupport::JSON.encode(rows)
            execution.retries.concat(rows)
            active_jobs.first.successfully_enqueued = true
            return 1
          end

          ids = insert_all!(rows, returning: %w[ active_job_id id ]).rows.to_h
          active_jobs.each do |job|
            job.provider_job_id = ids.fetch(job.job_id)
            job.successfully_enqueued = true
          end
          notify(rows) if SteamQueue.listen_notify
          active_jobs.size
        end

        def attributes_for(active_job, batch_id: nil, batch_callback: false)
          Concurrency.validate_included!(active_job.class)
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
            recorded_payload: recorded ? nil : data.except("arguments"), crashes: retried ? retried.crashes : 0,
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

    def job_class = payload["job_class"]

    # Puts a failed job back in the queue
    def retry!
      with_lock do
        raise ArgumentError, "Job #{id} is #{state}, not failed" unless failed?

        rebuild if batch_callback && started_at.nil?
        update!(state: self.class.send(:initial_state, key), error: nil, **NOT_INTERRUPTED)
        Batch.find_by(id: batch_id)&.reopen if batch_id && !batch_callback
      end
    end

    private
      # A callback of a batch that failed before it was enqueued, and doesn't have its key
      def rebuild
        job = ActiveJob::Base.deserialize(payload)
        job.send(:deserialize_arguments_if_needed)
        assign_attributes(self.class.send(:attributes_for, job, batch_id:, batch_callback:).slice(:key, :key_limit, :payload, :recorded_payload))
      end
  end
end
