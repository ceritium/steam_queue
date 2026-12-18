require "fugit"

module SteamQueue
  # Enqueues recurring jobs from any worker. When each one runs next is kept in the database,
  # so a run that was due while no worker was alive is enqueued by the first one that comes back.
  class Recurring
    # The workers with the schedule of the database enqueue each run in about a second. If it takes this long, there are none.
    TAKEOVER_AFTER = 60
    SYNC_RETRY_INTERVAL = 10
    # How many there are in each field of a cron until it starts over, from the last one: weekday, month, day, hour, minute, second
    CYCLES = [ 7, 12, 1, 24, 60, 60 ]

    Task = Data.define(:key, :job_class, :arguments, :keywords, :options, :schedule)

    class Record < SteamQueue::Record
      self.table_name = "steam_queue_recurring"
      attribute :next_run_at, Timestamp.new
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

    def self.task?(value) = value.is_a?(Hash) && (value.key?("schedule") || value.key?("class"))
    private_class_method :task?

    def initialize(config)
      @tasks = config.to_h { |key, options| [ key.to_s, build(key.to_s, options.symbolize_keys) ] }
      @unsynced = @tasks.values
    end

    # A task keeps its next run unless it's new or its schedule changed
    def sync
      return if @unsynced.empty?

      @next_sync = monotonic_now + SYNC_RETRY_INTERVAL
      # Removed from the configuration a while ago, not just unknown to this version during a deploy
      Record.where.not(key: @tasks.keys).where("next_run_at < now() - interval '7 days'").delete_all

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

      # In a cron, "every 90 minutes" is every hour, and "every 10 days" is also the 31st and the 1st. Fugit takes only the first
      # time of "every day at 8:15 and 17:30", the hours of "every 2 hours and 30 minutes", and every hour of "every 2 hours from
      # 8 to 18".
      def valid_schedule?(schedule)
        # Fugit would choose a random time after each run, even one later the same day
        return false if schedule.include?("~") || schedule.match?(/every\s+\d+\s*[a-z]+\s+and\s+\d/i)

        cron = Fugit.parse(schedule, multi: :fail)
        return false unless cron.is_a?(Fugit::Cron)
        return true if cron.original == schedule
        return false if schedule[/every\s+(\d+)\s*(?!st|nd|rd|th)[a-z]/i, 1].to_i > 1 && !cron.original.include?("*/")

        fields = cron.original.split.grep_v(/[a-z]/i).reverse
        fields.zip(CYCLES).all? { |field, size| (every = field[/\*\/(\d+)/, 1]&.to_i).nil? || (every.positive? && (size % every).zero?) }
      rescue ArgumentError
        false
      end

      def sync_task(task, now)
        record = Record.create_or_find_by!(key: task.key) { |new| schedule(new, task.schedule, now) }
        return if placed?(record, task, now)

        record.with_lock do
          # The first one may be old, if it waited for something
          now = Functions.call("clock_timestamp()")
          next if placed?(record, task, now)

          perform_later(task) if due.exists?(key: task.key)
          schedule(record, task.schedule, now).save!
        end
      end

      # If the database's clock was ahead, the next run can be too far away. Not if it's the second one from now, as the first
      # one may have just run.
      def placed?(record, task, now)
        record.schedule == task.schedule && record.next_run_at <= next_time(task.schedule, next_time(task.schedule, now))
      end

      def monotonic_now = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)

      def due
        Record.where(key: @tasks.keys).where("next_run_at <= now()")
      end

      # The job and the next run are committed together, so each run is enqueued exactly once.
      # Several missed runs are enqueued as a single one.
      def enqueue(key)
        Record.transaction do
          if record = due.lock("FOR UPDATE SKIP LOCKED").select("*, now() AS database_now").find_by(key: key)
            task = @tasks[key]
            # Another worker has a newer configuration, or an older one, during a deploy. The last one to start decides the
            # schedule, even if it's gone, e.g. because the deploy was rolled back.
            next if record.schedule != task.schedule && record.next_run_at > record.database_now - TAKEOVER_AFTER

            perform_later(task)
            schedule(record, record.schedule, record.database_now).save!
          end
        end
      end

      def perform_later(task)
        return task.job_class.set(task.options).perform_later(*task.arguments, **task.keywords) unless task.job_class.queue_adapter.is_a?(ActiveJob::QueueAdapters::SteamQueueAdapter)

        Job.enqueue_now(task.job_class.new(*task.arguments, **task.keywords).set(task.options))
      end

      # From the database's time: on a host whose clock is behind, its own could give the same run again
      def schedule(record, schedule, from)
        record.schedule = schedule
        record.next_run_at = next_time(schedule, from)
        record
      end

      def next_time(schedule, from)
        cron = Fugit.parse(schedule.strip)
        zone = cron.timezone || (Time.zone || Time.find_zone!("UTC")).tzinfo
        # Fugit skips days and runs when the clock changes, so it's given the local time as if it was UTC, which never does
        cron = Fugit::Cron.parse("#{cron.original.delete_suffix(cron.zone.to_s)} UTC")

        period = zone.period_for(from)
        loop do
          time = cron.next_time((from + period.observed_utc_offset).utc).to_t - period.observed_utc_offset
          change = period.end_transition&.at&.to_time
          if change && time >= change
            from, period = change - 1, zone.period_for(change)
          elsif cron.hours && repeated?(time, zone)
            from = time
          else
            return time
          end
        end
      end

      # Whether it's in the hour that the clock repeats at the end of summer time, for the second time
      def repeated?(time, zone)
        offset = zone.period_for(time).observed_utc_offset
        zone.periods_for_local((time + offset).utc).any? { |period| period.observed_utc_offset > offset }
      end
  end
end
