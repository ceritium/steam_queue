module SteamQueue
  # A set of jobs that enqueues other jobs when they finish. What's pending is read from the jobs themselves.
  class Batch < Record
    self.table_name = "steam_queue_batches"

    attribute :finished_at, Timestamp.new
    attribute :failed_at, Timestamp.new

    class AlreadyFinished < StandardError; end

    # The jobs enqueued inside a block, until it ends
    class Open
      attr_reader :id
      attr_accessor :size

      def initialize(id)
        @id = id
        @size = 0
      end
    end

    CALLBACKS = %i[ on_failure on_success on_finish ]
    # Of the database. The next sweep tries again.
    TEMPORARY_ERRORS = [ ActiveRecord::ConnectionNotEstablished, ActiveRecord::QueryAborted, ActiveRecord::TransactionRollbackError, ActiveRecord::LockWaitTimeout ]
    PENDING_STATES = Job.states.except("failed").values.join(", ")
    PENDING = "EXISTS (SELECT FROM steam_queue_jobs WHERE batch_id = steam_queue_batches.id AND NOT batch_callback AND state IN (#{PENDING_STATES}))"
    FAILED = "EXISTS (SELECT FROM steam_queue_jobs WHERE batch_id = steam_queue_batches.id AND NOT batch_callback AND state = #{Job.states[:failed]})"

    has_many :jobs, -> { where(batch_callback: false) }, class_name: "SteamQueue::Job"

    scope :finished, -> { where.not(finished_at: nil) }
    scope :unfinished, -> { where(finished_at: nil) }
    scope :unsettled, -> { unfinished.where("NOT #{PENDING} OR (failed_at IS NULL AND #{FAILED})") }

    class << self
      # The jobs that the block enqueues are committed together with the batch, or not at all.
      # Callbacks are job classes, or instances to give them arguments and options.
      def enqueue(on_success: nil, on_failure: nil, on_finish: nil, metadata: {}, &block)
        transaction(requires_new: true) do
          batch = create!(on_success:, on_failure:, on_finish:, metadata:)
          batch.add(&block) if block
          batch.settle if batch.total_jobs.zero?
          batch
        end
      end

      # The batch of the running job, either one of its jobs or one of its callbacks
      def current
        id = Execution.current&.batch_id
        find_by(id: id) if id
      end

      def open # :nodoc:
        ActiveSupport::IsolatedExecutionState[:steam_queue_open_batch]
      end

      def with_open(open)
        previous = self.open
        ActiveSupport::IsolatedExecutionState[:steam_queue_open_batch] = open
        yield
      ensure
        ActiveSupport::IsolatedExecutionState[:steam_queue_open_batch] = previous
      end

      # Enqueues the callbacks of the batches that are due, and returns the ids of those locked by someone else.
      # Only right if the jobs' end was committed before: the last two to finish at once don't see each other's.
      def settle(ids)
        unsettled.where(id: ids).ids.reject do |id|
          transaction { unfinished.lock("FOR UPDATE SKIP LOCKED").find_by(id: id)&.settle(keep_errors: true) }
        end
      end

      # For the batches whose last job ended without anyone settling them: the worker died, the job was deleted...
      def sweep
        unsettled.ids.each do |id|
          settle([ id ])
        rescue *ERRORS => error
          SteamQueue.report(error)
        end

        return unless SteamQueue.keep_batches_for

        where(id: finished.where(finished_at: ...SteamQueue.keep_batches_for.ago)
          .where("NOT EXISTS (SELECT FROM steam_queue_jobs WHERE batch_id = steam_queue_batches.id)").limit(1000)).delete_all
      end
    end

    CALLBACKS.each do |name|
      define_method(:"#{name}=") do |job|
        job = job.new if job.is_a?(Class)
        super(job&.serialize)
      end
    end

    def metadata=(hash)
      super(ActiveJob::Arguments.serialize([ hash ]).first)
    end

    def metadata
      ActiveJob::Arguments.deserialize([ super ]).first.with_indifferent_access
    end

    # Adds the jobs that the block enqueues. Always possible from a job of the batch, which keeps it unfinished.
    # Locks the batch until the transaction commits. That only makes others that add jobs wait, not workers.
    def add
      transaction(requires_new: true) do
        open = Open.new(id)
        self.class.with_open(open) { yield self }

        added = self.class.unfinished.where(id: id).update_all([ "total_jobs = total_jobs + ?", open.size ])
        raise AlreadyFinished, "Batch #{id} has already finished" if added.zero?
      end
      reload
    end

    # The caller must hold the lock on the batch. With keep_errors, a callback that can't be enqueued is kept as a failed job:
    # otherwise the batch would never finish, nor enqueue the others.
    def settle(keep_errors: false) # :nodoc:
      # A new statement, to see what was committed while waiting for the lock
      pending, failed = self.class.where(id: id).pick(Arel.sql(PENDING), Arel.sql(FAILED))

      if failed && !failed_at
        update!(failed_at: Time.current)
        enqueue_callback(on_failure, keep_errors)
      end

      unless pending
        update!(finished_at: Time.current)
        enqueue_callback(on_success, keep_errors) unless failed_at
        enqueue_callback(on_finish, keep_errors)
      end

      true
    end

    # Puts the failed jobs back in the queue. The batch finishes again, and enqueues its callbacks again, after them.
    def retry!
      transaction do
        jobs.failed.update_all("state = CASE WHEN key IS NULL THEN #{Job.states[:ready]} ELSE #{Job.states[:arriving]} END, error = NULL, " \
          "interruption = NULL, interrupted_by = NULL, crashes = 0, advanced = false")
          .tap { |retried| reopen if retried.positive? }
      end
    end

    def reopen # :nodoc:
      # In a statement before, so that the next one sees the jobs retried by whoever had the lock
      self.class.lock.where(id: id).pick(:id)
      self.class.where(id: id).update_all("finished_at = NULL, failed_at = CASE WHEN #{FAILED} THEN failed_at END")
      reload
    end

    def finished? = finished_at.present?
    def failed? = failed_at.present?
    def succeeded? = finished? && !failed?

    def pending_jobs = jobs.where.not(state: :failed).count
    def failed_jobs = jobs.failed.count

    # Finished jobs are deleted. While a job is retried it has two rows, hence the clamp.
    def completed_jobs
      counts = jobs.group(:state).count
      (total_jobs - counts.values.sum).clamp(0, total_jobs)
    end

    private
      def enqueue_callback(data, keep_errors)
        savepoint { build_callback(data) } if data
      rescue *TEMPORARY_ERRORS
        raise
      rescue *ERRORS => error
        raise unless keep_errors

        data = data.merge("job_id" => SecureRandom.uuid)
        job = Job.create!(active_job_id: data["job_id"], queue: data["queue_name"] || "default", priority: data["priority"] || 0, state: :failed,
          payload: data, recorded_payload: data.except("arguments"), error: SteamQueue.describe(error), batch_id: id, batch_callback: true)
        self.class.current_transaction.after_commit { SteamQueue.failed(job.id, error) }
      end

      # Active Record puts it off until the next query, but not for its own ones about the tables, which can also fail
      def savepoint
        self.class.transaction(requires_new: true) do
          self.class.with_connection(&:materialize_transactions)
          yield
        end
      end

      def build_callback(data)
        job = ActiveJob::Base.deserialize(data)
        begin
          # For its callbacks. An error of SQL would abort the whole transaction.
          savepoint { job.send(:deserialize_arguments_if_needed) }
        rescue ActiveJob::DeserializationError
          # It's the job who handles it
        end
        job.job_id = SecureRandom.uuid
        Job.enqueue_now(job, batch_id: id, batch_callback: true)
      end
  end
end
