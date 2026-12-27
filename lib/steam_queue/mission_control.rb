module SteamQueue
  # What Mission Control asks an adapter for. It's only loaded if the app has it.
  module MissionControl
    include ::MissionControl::Jobs::Adapter

    STATES = { pending: %w[ arriving ready ], failed: %w[ failed ], in_progress: %w[ running ], blocked: %w[ blocked ], scheduled: %w[ scheduled ] }
    # A job that is retried hasn't finished, and one that failed is still in Job
    FINISHED = %i[ succeeded discarded ]
    ORDERS = { failed: { id: :desc }, scheduled: { run_at: :asc, id: :asc }, finished: { finished_at: :desc, id: :desc } }
    # How many of the last jobs, and of the last executions, are read to know the queues that have none pending
    RECENT = 1000

    # Mission Control would look for the queue of each job among all of them, and fail without it
    module WithQueue
      def queue = ActiveJob::Queue.new(queue_name, queue_adapter: self.class.queue_adapter)
    end

    def supported_job_statuses = [ *STATES.keys, :finished ]

    def supported_job_filters(relation)
      %i[ queue_name job_class_name enqueued_at scheduled_at ].tap { |filters| filters.delete(:scheduled_at) if relation.finished? }
    end

    def supports_queue_pausing? = false

    def exposes_workers? = true

    def supports_recurring_tasks? = true

    def queues
      sizes = pending.group(:queue).count
      recent = [ Job.order(id: :desc), ExecutionRecord.order(finished_at: :desc) ].flat_map { |records| records.limit(RECENT).pluck(:queue) }
      (sizes.keys | recent).map { |name| { name: name, size: sizes.fetch(name, 0), active: true } }
    end

    def queue_size(name) = pending.where(queue: name).count

    def clear_queue(name) = pending.removable.where(queue: name).delete_all

    def jobs_count(relation)
      return runs(relation).size if relation.recurring_task_id
      return page(relation).count if relation.limit_value_provided?

      limit = ::MissionControl::Jobs.internal_query_count_limit
      count = records(relation).limit(limit + 1).count
      count > limit ? Float::INFINITY : count
    end

    def fetch_jobs(relation)
      proxies(relation.recurring_task_id ? runs(relation)[relation.offset_value, relation.limit_value].to_a : page(relation).to_a)
    end

    def find_job(job_id, relation)
      # Whatever its queue, as the links of Mission Control simplify the name, e.g. real.time to real-time
      jobs = records(relation).unscope(where: :queue).where(active_job_id: job_id)
      # Without a status, whatever the job is doing, or how it ended
      job = jobs.last || (ExecutionRecord.where(active_job_id: job_id).last unless relation.status)
      proxies([ job ]).first if job
    end

    def retry_all_jobs(relation) = Job.where(id: page(relation).select(:id)).retry_all

    def retry_job(job, relation) = change(job, relation, &:retry!)

    def discard_all_jobs(relation)
      raise ActiveJob::Errors::InvalidOperation, "Finished jobs can't be discarded" if relation.finished?

      Job.removable.where(id: page(relation).select(:id)).delete_all
    end

    def discard_job(job, relation) = change(job, relation, &:destroy)

    def dispatch_job(job, relation) = change(job, relation, &:run_now!)

    def fetch_workers(relation)
      processes.order(:id).offset(relation.offset_value).limit(relation.limit_value).map do |process|
        ::MissionControl::Jobs::Worker.new(queue_adapter: self, **worker(process))
      end
    end

    def count_workers(_relation) = processes.count

    def find_worker(id)
      process = processes.find_by(id: id)
      worker(process) if process
    end

    def recurring_tasks = tasks(Recurring::Record.where(removed_at: nil))

    def find_recurring_task(key) = tasks(Recurring::Record.where(key: key)).first

    def can_enqueue_recurring_task?(_key) = File.exist?(recurring_file)

    def enqueue_recurring_task(key) = recurring&.enqueue_now(key)

    private
      def pending = Job.where(state: STATES[:pending])

      def records(relation)
        conditions = { queue: relation.queue_name, process_id: relation.worker_id, created_at: relation.enqueued_at }
        records = if relation.finished?
          ExecutionRecord.where(outcome: FINISHED, **{ finished_at: relation.finished_at }.compact)
        else
          Job.where({ state: STATES[relation.status], run_at: relation.scheduled_at }.compact)
        end
        records = records.where(conditions.compact)
        return records unless relation.job_class_name

        # The first thing in the payload. PostgreSQL can't read it as JSON if any argument has a null byte.
        records.where("starts_with(payload::text, ?)", { job_class: relation.job_class_name }.to_json.chomp("}"))
      end

      def page(relation) = records(relation).order(ORDERS.fetch(relation.status, :id)).offset(relation.offset_value).limit(relation.limit_value)

      # The jobs of the last runs of a recurring task, or their last executions. There are 100 runs at most.
      def runs(relation)
        ids = Recurring::Run.where(key: relation.recurring_task_id).order(id: :desc).pluck(:active_job_id)
        records = [ ExecutionRecord, Job ].flat_map { |model| model.where(active_job_id: ids).order(:id).to_a }.index_by(&:active_job_id)
        ids.filter_map { |id| records[id] }
      end

      def proxies(records)
        failed = records.select { |record| record.is_a?(Job) && record.failed? }.map(&:active_job_id)
        failed_at = failed.any? ? ExecutionRecord.where(active_job_id: failed).group(:active_job_id).maximum(:finished_at) : {}

        records.map do |record|
          payload = { "arguments" => [] }.merge(record.try(:recorded_payload) || record.payload)
          arguments = ::MissionControl::Jobs.job_arguments_filter.apply_to(payload["arguments"])
          raw_data = record.as_json(except: :recorded_payload)
          attributes = {
            raw_data: raw_data.merge("payload" => payload), filtered_raw_data: raw_data.merge("payload" => payload.merge("arguments" => arguments)),
            blocked_by: record.key, **(record.is_a?(Job) ? attributes_of_job(record, failed_at) : attributes_of_execution(record))
          }
          # Its queue can have changed since it was enqueued
          job = ActiveJob::JobProxy.new(payload.merge("queue_name" => record.queue)).extend(WithQueue)
          job.tap { attributes.each { |name, value| job.public_send(:"#{name}=", value) } }
        end
      end

      def attributes_of_job(job, failed_at)
        status = STATES.find { |_, states| states.include?(job.state) }.first
        case status
        when :scheduled then { status:, scheduled_at: job.run_at }
        when :in_progress then { status:, worker_id: job.process_id, started_at: job.started_at }
        # Without the record of its execution, it only knows when it started
        when :failed then { status:, last_execution_error: execution_error(job.error), failed_at: failed_at[job.active_job_id] || job.started_at || job.created_at }
        else { status: }
        end
      end

      # Mission Control counts the duration from scheduled_at
      def attributes_of_execution(execution) = { status: :finished, finished_at: execution.finished_at, scheduled_at: execution.started_at }

      # Splits what SteamQueue.describe joined. The message can have several lines.
      def execution_error(text)
        first, *rest = text.to_s.lines(chomp: true)
        backtrace = rest.reverse.take_while { |line| line.match?(/:\d+(:in .*)?\z/) }.reverse
        error_class, message = [ first, *rest.first(rest.size - backtrace.size) ].join("\n").split(": ", 2)
        ActiveJob::ExecutionError.new(error_class:, message:, backtrace:)
      end

      # It can have changed since the page was loaded, e.g. if a worker already took it
      def change(job, relation)
        record = records(relation).where(active_job_id: job.job_id).last unless relation.finished?
        (record && yield(record)) or raise ActiveJob::Errors::JobNotFoundError.new(job, relation)
      rescue ArgumentError
        raise ActiveJob::Errors::JobNotFoundError.new(job, relation)
      end

      # Those that were given up for dead have no heartbeat
      def processes = ProcessRecord.where("last_heartbeat_at > '-infinity'")

      def worker(process)
        { id: process.id, name: "PID: #{process.pid}", hostname: process.hostname, last_heartbeat_at: process.last_heartbeat_at,
          configuration: process.slice(:started_at, :alive_threshold), raw_data: process.as_json }
      end

      # What each task runs is only in the file
      def tasks(records)
        last_enqueued_at = Recurring::Run.where(key: records.map(&:key)).group(:key).maximum(:created_at)
        config = recurring
        records.map do |record|
          task = config&.task(record.key)
          { id: record.key, schedule: record.schedule, next_time: record.next_run_at, last_enqueued_at: last_enqueued_at[record.key],
            **(task ? { job_class_name: task.job_class.name, arguments: task.arguments + [ task.keywords ].compact_blank, queue_name: task.options[:queue], priority: task.options[:priority] } : {}) }
        end
      end

      def recurring = (Recurring.from_file(recurring_file, Rails.env) if File.exist?(recurring_file))

      def recurring_file = Rails.root.join(CLI::DEFAULT_RECURRING_FILE).to_s
  end
end

ActiveJob::QueueAdapters::SteamQueueAdapter.include SteamQueue::MissionControl
