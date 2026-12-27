module SteamQueue
  class Job < Record
    self.table_name = "steam_queue_jobs"

    attribute :run_at, Timestamp.new
    attribute :created_at, Timestamp.new

    # Also hardcoded in functions.sql
    enum :state, { arriving: 0, ready: 1, blocked: 2, running: 3, failed: 4, scheduled: 5 }

    MINIMUM_PRIORITY = -2**31

    # Deleting a job that holds a slot would leave the jobs blocked behind it waiting
    before_destroy { throw :abort if lock!.running? || (ready? && key) }
    # The ones that can be deleted, also with delete_all
    scope :removable, -> { where.not(state: :running).where("state <> 1 OR key IS NULL") }

    class << self
      # As #retry!, for many. Returns how many.
      def retry_all
        # Those that ran apart from their limit, one by one. PostgreSQL can't read a payload as JSON if any argument has a null byte.
        apart = "key IS NULL AND strpos(payload::text, '\"steam_queue_limit\":[') > 0"
        transaction do
          # Found before changing the others, as the ones to retry can be the first of a query
          jobs = failed.where(apart).order(:id).lock.to_a
          others = failed.where("NOT (#{apart})")
          Notifier.notify(unscoped.where(id: others.select(:id)).distinct.pluck(:queue)) if SteamQueue.listen_notify
          count = others.update_all("state = CASE WHEN key IS NULL THEN 1 ELSE 0 END, error = NULL, interruption = NULL, crashes = 0")
          jobs.each(&:retry!).size + count
        end
      end

      # Only inserts: taking a lock on the key here would hold it until the caller's transaction ends.
      def enqueue_all(active_jobs)
        return 0 if active_jobs.empty?

        writing { insert(active_jobs) }
      end

      # For the jobs that must be committed with the current transaction. #enqueue could defer them until after the commit,
      # and lose them
      def enqueue_now(active_job)
        active_job.run_callbacks(:enqueue) { enqueue_all([ active_job ]) }
      end

      # Whether there's anything to admit or to claim
      def pending?
        Functions.call("steam_queue_pending()")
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
      def finish(id, process_id, outcome = :succeeded, error = nil, retry_row: nil)
        if retry_row
          granted = transaction { finish(id, process_id, outcome, error).tap { |finished| writing { insert!(retry_row) } if finished } }
          notify([ retry_row ]) if granted && SteamQueue.listen_notify
          return granted
        end

        Functions.call("steam_queue_finish(?, ?, ?, ?::text, ?)", id, process_id, ExecutionRecord.outcomes.fetch(outcome), error, !!SteamQueue.keep_executions_for)
      end

      private
        def insert(active_jobs)
          running, active_jobs = active_jobs.partition(&:steam_queue_execution)
          running.each do |job|
            row = attributes_for(job)
            # It's inserted later, when the job can't rescue an error anymore
            ActiveSupport::JSON.encode(row)
            job.steam_queue_execution.retry_row = row
            job.successfully_enqueued = true
          end
          return running.size if active_jobs.empty?

          rows = active_jobs.map { |job| attributes_for(job) }
          ids = insert_all!(rows, returning: %w[ active_job_id id ]).rows.to_h
          active_jobs.each do |job|
            job.provider_job_id = ids.fetch(job.job_id)
            job.successfully_enqueued = true
          end
          notify(rows) if SteamQueue.listen_notify
          running.size + active_jobs.size
        end

        def attributes_for(active_job)
          Concurrency.validate_included!(active_job.class)
          data = active_job.serialize
          key, limit = data["steam_queue_limit"]
          scheduled_at = active_job.scheduled_at if active_job.scheduled_at&.future?
          recorded = SteamQueue.record_arguments && active_job.class.log_arguments?

          {
            active_job_id: active_job.job_id, queue: active_job.queue_name.presence || "default", priority: active_job.priority || 0,
            key: key, key_limit: limit, run_at: scheduled_at, payload: data, state: initial_state(key, scheduled_at),
            recorded_payload: recorded ? nil : data.except("arguments")
          }
        end

        def notify(rows)
          Notifier.notify(rows.reject { |row| row[:state] == :scheduled }.pluck(:queue).uniq)
        end

        def initial_state(key, scheduled_at = nil)
          if scheduled_at then :scheduled
          elsif key then :arriving
          else :ready
          end
        end
    end

    def job_class = payload["job_class"]

    # Puts a failed job back in the queue, with its limit even if it ran apart from it
    def retry!
      with_lock do
        raise ArgumentError, "Job #{id} is #{state}, not failed" unless failed?

        self.key, self.key_limit = payload["steam_queue_limit"] unless key
        update!(state: self.class.send(:initial_state, key), error: nil, interruption: nil, crashes: 0)
        notify
      end
    end

    # Without waiting for its time or, if it's blocked, for a slot: it runs apart from its limit
    def run_now!
      with_lock do
        if scheduled? then update!(state: self.class.send(:initial_state, key))
        elsif blocked? then update!(state: :ready, key: nil, key_limit: nil)
        else raise ArgumentError, "Job #{id} is #{state}, not scheduled nor blocked"
        end
        notify
      end
    end

    private
      def notify
        Notifier.notify([ queue ]) if SteamQueue.listen_notify
      end
  end
end
