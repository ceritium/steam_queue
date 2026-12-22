require "fugit"

module SteamQueue
  # Enqueues recurring jobs from any worker. When each one runs next is kept in the database,
  # so a run that was due while no worker was alive is enqueued by the first one that comes back.
  class Recurring
    # The workers with the schedule of the database enqueue each run in about a second. If it takes this long, there are none.
    TAKEOVER_AFTER = 60
    SYNC_RETRY_INTERVAL = 10
    # More than a deploy takes
    REPORT_AFTER = 5 * 60

    Task = Data.define(:key, :job_class, :arguments, :keywords, :options, :schedule)

    class Record < SteamQueue::Record
      self.table_name = "steam_queue_recurring"
      attribute :next_run_at, Timestamp.new
      attribute :removed_at, Timestamp.new

      # For health checks, as nobody reports a run while no worker is alive
      scope :overdue, -> { where(removed_at: nil).where("next_run_at < now() - interval '#{REPORT_AFTER} seconds'") }

      def runs = Run.where(key: key).order(id: :desc)
    end

    # A run that was enqueued, linked to its job by active_job_id
    class Run < SteamQueue::Record
      self.table_name = "steam_queue_recurring_runs"
      attribute :run_at, Timestamp.new
      attribute :created_at, Timestamp.new

      # Of each task. By number and not by age, so that there are always some of a monthly task.
      KEPT = 100

      def self.record(key, run_at, job)
        create!(key: key, run_at: run_at, active_job_id: job.job_id)
        where(key: key).where("id <= (?)", where(key: key).order(id: :desc).offset(KEPT).limit(1).select(:id)).delete_all
      end

      # Only while the job hasn't finished, or if it failed
      def job = Job.find_by(active_job_id: active_job_id)

      def executions = ExecutionRecord.where(active_job_id: active_job_id).order(:id)

      # The state of the job or the outcome of its last execution. Nil if its record was already deleted.
      def status = job&.state || executions.last&.outcome

      def error = job&.error || executions.last&.error
    end

    # Reported, not raised, when a run is enqueued late or skipped
    class MissedRun < StandardError
      attr_reader :key, :run_at

      def initialize(key, run_at, reason)
        @key, @run_at = key, run_at
        super("The run of the recurring task #{key} at #{run_at.in_time_zone} #{reason}")
      end
    end

    # Either the tasks themselves or the tasks under each environment
    def self.from_file(path, env)
      config = ActiveSupport::ConfigurationFile.parse(path) || {}
      return new(config[env] || {}) if config.key?(env) && !task?(config[env])

      # There can be templates next to the environments, which look like tasks
      nested = config.values.any? { |value| value.is_a?(Hash) && !task?(value) && value.values.any? { |inner| task?(inner) } }
      new(!nested && config.values.any? { |value| task?(value) } ? config : {})
    end

    def any? = @tasks.any?

    def task(key) = @tasks[key]

    # Apart from its schedule. Returns the job, or nil if there's no such task.
    def enqueue_now(key)
      task = task(key) or return
      Record.transaction { perform_later(task, Functions.call("now()")) }
    end

    def self.task?(value) = value.is_a?(Hash) && (value.key?("schedule") || value.key?("class"))
    private_class_method :task?

    # Without a configuration, not even an empty one, it doesn't know which tasks were removed
    def initialize(config)
      @configured = !config.nil?
      @tasks = config.to_h { |key, options| [ key.to_s, build(key.to_s, options.symbolize_keys) ] }
      @unsynced = @tasks.values
    end

    # A task keeps its next run unless it's new, it was removed or its schedule changed
    def sync
      return unless @configured

      @next_sync = monotonic_now + SYNC_RETRY_INTERVAL
      Record.where.not(key: @tasks.keys).where(removed_at: nil).update_all("removed_at = now()")

      # Not the host's clock, as in #schedule
      now = Functions.call("now()")
      @unsynced = @unsynced.reject do |task|
        sync_task(task, now)
        true
      rescue *ERRORS => error
        SteamQueue.report(error)
        false
      end
    rescue => error
      SteamQueue.report(error)
    end

    def enqueue_due
      return if @tasks.empty?

      sync if @unsynced.any? && monotonic_now >= @next_sync

      SteamQueue.silence { due.pluck(:key) }.each do |key|
        enqueue(key)
      rescue *ERRORS => error
        SteamQueue.report(error)
      end
    end

    private
      def build(key, options)
        raise ArgumentError, "Recurring task #{key} has an invalid schedule: #{options[:schedule].inspect}" unless valid_schedule?(options[:schedule].to_s.strip)

        job_class = options[:class].to_s.safe_constantize
        raise ArgumentError, "Recurring task #{key} needs the class of a job, got #{options[:class].inspect}" unless job_class.respond_to?(:perform_later)

        arguments = Array.wrap(options[:args]).dup
        keywords = arguments.extract_options!.symbolize_keys
        Task.new(key:, job_class:, arguments:, keywords:, options: options.slice(:queue, :priority), schedule: options[:schedule].to_s.strip)
      end

      def valid_schedule?(schedule)
        # Fugit would choose a random time after each run, even one later the same day
        !schedule.include?("~") && Fugit.parse(schedule, multi: :fail).is_a?(Fugit::Cron)
      rescue ArgumentError
        false
      end

      def sync_task(task, now)
        record = Record.create_or_find_by!(key: task.key) { |new| schedule(new, task.schedule, now) }
        return if record.schedule == task.schedule && !record.removed_at

        report_missed do
          record.with_lock do
            next if record.schedule == task.schedule && !record.removed_at

            # Not the time given, which is old if it waited for the lock
            now = Functions.call("clock_timestamp()")
            run_at, removed_at = record.next_run_at, record.removed_at
            if removed_at || run_at > now
              schedule(record, task.schedule, now).save!
              MissedRun.new(task.key, run_at, "was skipped, as the task was removed at #{removed_at.in_time_zone}") if run_at <= now
            else
              run(record, task, task.schedule, now)
            end
          end
        end
      end

      # Once it's committed
      def report_missed
        missed = yield
        SteamQueue.report(missed) if missed
      end

      def monotonic_now = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)

      def due
        Record.where(key: @tasks.keys).where("next_run_at <= now()")
      end

      # The job and the next run are committed together, so each run is enqueued exactly once.
      # Several missed runs are enqueued as a single one.
      def enqueue(key)
        report_missed do
          Record.transaction do
            record = due.lock("FOR UPDATE SKIP LOCKED").select("*, now() AS database_now").find_by(key: key) or next
            task = @tasks[key]
            # Another worker has a newer configuration, or an older one, during a deploy. The last one to start decides the
            # schedule, even if it's gone, e.g. because the deploy was rolled back.
            next if record.schedule != task.schedule && record.next_run_at > record.database_now - TAKEOVER_AFTER

            # Even if it's marked as removed: during a deploy, a worker with the previous configuration can do it
            run(record, task, record.schedule, record.database_now)
          end
        end
      end

      def run(record, task, schedule, now)
        run_at = record.next_run_at
        perform_later(task, run_at)
        schedule(record, schedule, now).save!
        MissedRun.new(task.key, run_at, "was enqueued at #{now.in_time_zone}. Any others missed in between were skipped") if run_at < now - REPORT_AFTER
      end

      def perform_later(task, run_at)
        return task.job_class.set(task.options).perform_later(*task.arguments, **task.keywords) unless task.job_class.queue_adapter.is_a?(ActiveJob::QueueAdapters::SteamQueueAdapter)

        job = task.job_class.new(*task.arguments, **task.keywords).set(task.options)
        Job.enqueue_now(job)
        Run.record(task.key, run_at, job) if job.successfully_enqueued?
        job
      end

      # From the database's time: on a host whose clock is behind, its own could give the same run again
      def schedule(record, schedule, from)
        record.schedule = schedule
        record.next_run_at = next_time(schedule, from)
        record.removed_at = nil
        record
      end

      def next_time(schedule, from)
        cron = Fugit.parse(schedule.strip)
        # Fugit would take the time zone of the environment before the app's
        cron = Fugit.parse("#{cron.original} #{Time.zone&.tzinfo&.name || "UTC"}") unless cron.timezone
        cron.next_time(from.utc).to_t
      end
  end
end
