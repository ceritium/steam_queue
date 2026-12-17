require "fugit"

module SteamQueue
  # Enqueues recurring jobs from any worker. When each one runs next is kept in the database,
  # so a run that was due while no worker was alive is enqueued by the first one that comes back.
  class Recurring
    # The workers with the schedule of the database enqueue each run in about a second. If it takes this long, there are none.
    TAKEOVER_AFTER = 60

    Task = Data.define(:key, :job_class, :arguments, :keywords, :options, :schedule)

    class Record < ActiveRecord::Base
      self.table_name = "steam_queue_recurring"
    end

    # Either the tasks themselves or the tasks under each environment
    def self.from_file(path, env)
      config = ActiveSupport::ConfigurationFile.parse(path) || {}
      flat = config.values.all? { |value| value.is_a?(Hash) && value.key?("schedule") }
      new(flat ? config : config[env] || {})
    end

    def initialize(config)
      @tasks = config.to_h { |key, options| [ key.to_s, build(key.to_s, options.symbolize_keys) ] }
    end

    # A task keeps its next run unless it's new or its schedule changed
    def sync
      return if @tasks.empty?

      # Removed from the configuration a while ago, not just unknown to this version during a deploy
      Record.where.not(key: @tasks.keys).where("next_run_at < now() - interval '7 days'").delete_all

      @tasks.each_value do |task|
        record = Record.create_or_find_by!(key: task.key) { |new| schedule(new, task.schedule, Time.current) }
        next if record.schedule == task.schedule

        record.with_lock do
          perform_later(task) if due.exists?(key: task.key)
          schedule(record, task.schedule, Time.current).save!
        end
      end
    end

    def enqueue_due
      return if @tasks.empty?

      SteamQueue.silence { due.pluck(:key) }.each do |key|
        enqueue(key)
      rescue => error
        SteamQueue.report(error)
      end
    end

    private
      def build(key, options)
        raise ArgumentError, "Recurring task #{key} has an invalid schedule: #{options[:schedule].inspect}" unless Fugit.parse(options[:schedule].to_s).is_a?(Fugit::Cron)

        job_class = options[:class].to_s.safe_constantize
        raise ArgumentError, "Recurring task #{key} needs the class of a job, got #{options[:class].inspect}" unless job_class.respond_to?(:perform_later)

        arguments = Array.wrap(options[:args]).dup
        keywords = arguments.extract_options!.symbolize_keys
        Task.new(key:, job_class:, arguments:, keywords:, options: options.slice(:queue, :priority), schedule: options[:schedule].to_s)
      end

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
        record.next_run_at = Fugit.parse(schedule).next_time(from.in_time_zone).to_t
        record
      end
  end
end
