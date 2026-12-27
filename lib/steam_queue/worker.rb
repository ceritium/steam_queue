require "concurrent/map"
require "securerandom"

module SteamQueue
  class Worker
    BATCH_SIZE = 500
    DEFAULT_THREADS = 5
    RECURRING_INTERVAL = 1
    ADMISSION_RETRY_INTERVAL = 0.05
    SWEEP_INTERVAL = 600
    # A long transaction keeps dead rows from being vacuumed, and some queries read them all.
    # They wait for this many times what they took the last time, so they never take most of the time.
    BACKOFF = 10
    # A single slow query, e.g. because the database stalled, must not put them off for minutes
    MAX_BACKOFF = 10
    # Other workers may have claimed them
    MAX_GRANTED = 20

    class ThreadKilled < StandardError; end

    # A job that this process is running. It isn't its id, as the same process can run it again if it fails and is retried.
    class Token
      attr_accessor :execution
    end

    attr_reader :process_id, :shutdown_timeout
    attr_writer :supervisor_pid

    def initialize(queues: "*", threads: nil, fibers: nil, polling_interval: 0.1, shutdown_timeout: 25,
                   heartbeat_interval: 10, alive_threshold: 60, recurring: nil)
      raise ArgumentError, "Choose either threads or fibers" if threads && fibers
      { polling_interval:, shutdown_timeout:, heartbeat_interval:, alive_threshold: }.each do |name, value|
        raise ArgumentError, "#{name} must be a number of seconds, got #{value.inspect}" unless value.is_a?(Numeric) && !value.negative?
      end
      raise ArgumentError, "alive_threshold must be greater than heartbeat_interval" unless alive_threshold > heartbeat_interval

      @queues = Queues.new(queues)
      @groups = []
      # The priority and id of the last job claimed from each queue
      @last_claimed = {}
      @polling_interval = polling_interval
      @shutdown_timeout = shutdown_timeout
      @heartbeat_interval = heartbeat_interval
      @alive_threshold = alive_threshold
      @recurring = recurring.is_a?(Recurring) ? recurring : Recurring.new(recurring)
      @next_recurring = @next_admission = @next_full_claim = @next_look = @next_check = 0
      # Not all the workers of a deploy at once
      @next_sweep = now + rand * SWEEP_INTERVAL

      @instance_id = SecureRandom.uuid
      @wake = Thread::Queue.new
      @granted = Thread::Queue.new
      @granted_ids = []
      @running = Concurrent::Map.new
      @pool = (fibers ? FiberPool : ThreadPool).new(fibers || threads || DEFAULT_THREADS) { @wake << true }
    end

    # Blocks until #stop is called, from a signal handler or another thread
    def run
      Functions.ensure!
      warn_about_settings
      OpenTransactions.watch
      # Rails waits for all the connections to be given back before it reloads the code
      return work if defined?(::Rails.application) && ::Rails.application&.config&.reloading_enabled?

      # With a connection of its own, so that its heartbeats don't have to wait for the jobs to give theirs back
      Record.connection_pool.with_connection { work }
    end

    def stop
      @stopping = true
      @wake << true
    end

    # For the supervisor, which has a copy of the worker, once the process that ran it is dead
    def release_dead(crashed:)
      ProcessRecord.where(instance_id: @instance_id).ids.each do |id|
        ProcessRecord.release(id, crashed: crashed)
      end
    end

    def to_s
      "#{@pool.size} #{@pool.class.name.demodulize.delete_suffix("Pool").downcase}s, queues: #{@queues}"
    end

    private
      def warn_about_settings
        connections = Record.connection_pool.max_connections
        if @pool.is_a?(ThreadPool) && connections && connections <= @pool.size
          SteamQueue.warn "#{@pool.size} threads need #{@pool.size + 1} database connections, and the pool has #{connections}. " \
            "Jobs can fail waiting for one. Increase max_connections in config/database.yml"
        end

        if ActiveJob::Base.try(:enqueue_after_transaction_commit)
          SteamQueue.warn "Jobs aren't committed with the transaction that enqueues them, and are lost if the process dies in " \
            "between. Set ActiveJob::Base.enqueue_after_transaction_commit = false in an initializer"
        end

        isolation = Functions.call("current_setting('default_transaction_isolation')")
        if isolation != "read committed"
          SteamQueue.warn "default_transaction_isolation is #{isolation}, and with anything but read committed the jobs with a " \
            "concurrency limit can be left waiting. Set it only in the transactions that need it"
        end
      end

      def work
        @recurring.sync
        @pool.start
        register
        listen if SteamQueue.listen_notify
        start_watchdog

        tick until @stopping || orphaned? || died = @pool.dead?
        raise Pool::Died, "A job killed the thread that runs them" if died
      ensure
        begin
          shutdown(crashed: died) if @process_id
        ensure
          @watchdog&.kill
        end
      end

      # A slow query, or a callback of a recurring job, can hold up the main loop. The other workers would give this one up
      # for dead, and fail the jobs that it's running.
      def start_watchdog
        @watchdog = Thread.new do
          loop do
            sleep @heartbeat_interval
            # Not if they're failing: the jobs of a worker that can't do anything are for the others
            ProcessRecord.heartbeat_outside_pool(@process_id) if now - @next_heartbeat > @heartbeat_interval / 2.0
            notify_overruns
          rescue => error
            SteamQueue.report(error)
          end
        end
        @watchdog.name = "steam_queue-watchdog"
      end

      # In a thread of its own, as a callback can take long, or hang like the job
      def notify_overruns
        overruns = @running.values.filter_map { |token| token.execution&.overrun }
        Thread.new { overruns.each { |overrun| Overrun.notify(overrun) } } if overruns.any?
      end

      def listen
        @listener = Listener.new(@queues) { @wake << true }
        @listener.start
      end

      def orphaned?
        @supervisor_pid && ::Process.ppid != @supervisor_pid
      end

      # Whether it would always fail, e.g. because the key of the retry is too long
      def invalid?(failure)
        !failure.is_a?(ActiveRecord::ActiveRecordError) || failure.cause.is_a?(PG::DataException)
      end

      # If something fails the rest goes on: what can't be admitted must not stop what can be claimed
      def tick
        @failed = false
        attempt { maintain } if now >= @next_heartbeat
        attempt { enqueue_recurring } if now >= @next_recurring
        attempt { look } if @woken || now >= @next_look
        admitted = attempt { admit } if @admission_pending
        attempt { claim } if @full_claim_pending
        attempt { sweep_keys } if now >= @next_sweep

        if @failed
          wait(1)
          @woken = true
        elsif admitted != BATCH_SIZE then idle
        end
      end

      # Something that wakes it up usually leaves jobs. If not, it asks first, unless asking is slow.
      def look
        pending = @woken || now < @next_check || backing_off(->(time) { @next_check = time }) { Job.pending? }
        @admission_pending = @full_claim_pending = true if pending
        @next_look = now + @polling_interval
        @woken = false
      end

      def attempt(&)
        renewing_connection(&)
      rescue *ERRORS => error
        @failed = true
        SteamQueue.report(error)
        nil
      end

      # After an error the next try has another connection. This one can be read-only, if it was opened during a failover, or
      # have the settings that a job left behind, and it would fail forever.
      def renewing_connection
        Record.connection_pool.with_connection do |connection|
          yield
        rescue ActiveRecord::StatementInvalid
          connection.disconnect!
          raise
        end
      end

      def idle
        times = [ @next_look, @next_sweep, @next_heartbeat ]
        times << @next_recurring if @recurring.any?
        times << @next_admission if @admission_pending
        times << @next_full_claim if @full_claim_pending && @partial_claim
        @woken = wait((times.min - now).clamp(0, nil))
      end

      # Returns nil if it's too soon
      def admit
        return if now < @next_admission

        admitted = backing_off(->(time) { @next_admission = time }) { Job.admit(BATCH_SIZE) }
        @next_admission = [ @next_admission, now + ADMISSION_RETRY_INTERVAL ].max unless admitted
        # It goes on after a full batch, as there can be more
        @next_admission = 0 if admitted == BATCH_SIZE
        @admission_pending = !admitted || admitted == BATCH_SIZE
        # They can be before the last job it claimed. Even if there are none: another worker may have admitted them meanwhile.
        @full_claim_pending = true if admitted
        admitted
      end

      # Continues after the last job it claimed from each queue, and starts over from time to time in case there are new ones before it.
      # The jobs that got the slot of one that finished here are often before it, but their ids are known.
      def claim
        capacity = @pool.available
        @partial_claim = capacity.positive? && now < @next_full_claim
        return if capacity.zero?

        @granted_ids << @granted.pop until @granted.empty?
        if !@partial_claim
          @granted_ids.clear
          jobs = backing_off(->(time) { @next_full_claim = time }) do
            @groups = @queues.groups(@last_claimed.keys - [ "*" ])
            Job.claim(@process_id, @groups, capacity)
          end
          @full_claim_pending = false
          @last_claimed.clear if jobs.any?
        elsif @last_claimed.any?
          jobs = SteamQueue.silence { Job.claim(@process_id, @groups, capacity, after: @last_claimed, granted: @granted_ids) }
          @granted_ids = jobs.size == capacity ? (@granted_ids - jobs.map(&:first)).last(MAX_GRANTED) : []
        else
          return
        end
        start(jobs)
        jobs.each do |job|
          [ job.last, "*" ].each { |queue| @last_claimed[queue] = [ @last_claimed[queue], job.values_at(2, 0) ].compact.max }
        end
      end

      def start(jobs)
        process_id = @process_id
        jobs.each do |id, payload, _priority, interruption|
          token = @running[[ process_id, id ]] = Token.new
          @pool.post { perform(token, id, process_id, payload, interruption) }
        end
      end

      def perform(token, id, process_id, payload, interruption)
        outcome, error = :failed, killed
        outcome, error, retry_row = execute { token.execution = Execution.new(id, payload, interruption) }
      ensure
        finish(token, id, process_id, outcome, error, retry_row)
        # Not if it couldn't finish, or it would be taken for a lost claim and run again
        @running.delete_pair([ process_id, id ], token)
      end

      def killed = ThreadKilled.new("The job killed the thread that ran it")

      def execute
        begin
          execution = yield
          execution.perform
          outcome, error = execution.outcome, execution.error
        rescue Exception => error
          outcome = :failed
        end

        left_open = OpenTransactions.discard || execution&.left_open
        outcome, error = :failed, OpenTransactions::LeftOpen.new if left_open && outcome != :failed
        # A job that fails is kept, so it must not be retried too
        [ outcome, error, (execution.retry_row unless outcome == :failed) ]
      end

      # Retries for as long as it takes: the job already ran, and nobody else can finish it while this process is alive.
      def finish(token, id, process_id, outcome, error, retry_row)
        delay = 0.1
        begin
          return if @abandoned || !@running[[ process_id, id ]].equal?(token)

          granted = renewing_connection { Job.finish(id, process_id, outcome, error && SteamQueue.describe(error), retry_row:) }
          @granted << granted if granted&.positive?
          # As jobs are run, so that the connections it uses are given back
          ActiveJob::Callbacks.run_callbacks(:execute) { SteamQueue.failed(id, error) } if granted && outcome == :failed
        rescue => failure
          SteamQueue.report(failure)
          if retry_row && invalid?(failure)
            outcome, error, retry_row = :failed, failure, nil
            retry
          end
          sleep delay
          delay = [ delay * 2, 5 ].min
          retry
        end
      end

      def maintain
        # If it was late, e.g. because the database was down or its clock changed, the others may be too. They're given until
        # the next one.
        in_time = 0..(@heartbeat_interval + @alive_threshold) / 2.0
        late = !in_time.cover?(now - @last_heartbeat)
        @next_heartbeat = now + [ @heartbeat_interval, 1 ].min
        elapsed = ProcessRecord.heartbeat(@process_id)
        schedule_heartbeat

        # If not, it was pruned while alive, and its running jobs aren't its own anymore
        elapsed ? attempt { release_lost_claims } : register
        attempt { reap } unless late || !in_time.cover?(elapsed)
        SteamQueue.silence { attempt { ExecutionRecord.clear(SteamQueue.keep_executions_for.ago) } } if SteamQueue.keep_executions_for
      end

      def schedule_heartbeat
        @last_heartbeat = now
        @next_heartbeat = now + @heartbeat_interval
      end

      def reap
        @wake << true while ProcessRecord.reap(@alive_threshold)
      end

      # A few keys each time, so that it doesn't hold up the jobs. See docs/adr/0001-sweeping-keys.md.
      def sweep_keys
        @last_swept = backing_off(->(time) { @next_sweep = time }) { Job.sweep_keys(@last_swept || "") }
        @next_sweep = now + SWEEP_INTERVAL unless @last_swept
      end

      # Claims that committed but whose response never arrived, e.g. because the connection dropped. Only those made before the
      # heartbeat, as the server can run this query late, if its connection dropped too.
      def release_lost_claims
        heartbeat = ProcessRecord.where(id: @process_id).pick(Arel.sql("last_heartbeat_at::text"))
        running_ids = @running.keys.filter_map { |process_id, id| id if process_id == @process_id }
        lost = Job.running.where(process_id: @process_id).where.not(id: running_ids).where("started_at < ?::timestamptz", heartbeat)
        released = Job.where(id: lost.lock("FOR UPDATE SKIP LOCKED").select(:id)).update_all(state: :ready, process_id: nil)
        @wake << true if released.positive?
      end

      def enqueue_recurring
        @next_recurring = now + RECURRING_INTERVAL
        @wake << true if @recurring.enqueue_due.present?
      end

      def register
        @process_id = ProcessRecord.register(@instance_id, alive_threshold: @alive_threshold)
        schedule_heartbeat
      end

      def shutdown(crashed: false)
        @listener&.stop
        @pool.close
        if drained?
          # What's left without an execution never started, and can't anymore
          @running.each_pair { |key, token| @running.delete(key) unless token.execution }
          attempt { release_lost_claims if ProcessRecord.heartbeat(@process_id) }
          return release(crashed:)
        end

        # Jobs must be dead before they're released, or they'd run twice at the same time
        @abandoned = true
        @pool.kill
        release(crashed:) if @pool.wait(5)
      end

      def drained?
        deadline = now + @shutdown_timeout
        loop do
          return true if @pool.wait([ @heartbeat_interval, deadline - now ].min.clamp(0, nil))
          return false if now >= deadline

          begin
            renewing_connection { ProcessRecord.heartbeat(@process_id) }
          rescue => error
            SteamQueue.report(error)
          end
        end
      end

      def release(crashed:)
        ProcessRecord.release(@process_id, crashed: !!crashed)
        true
      end

      # Whether something woke it up. What comes just after the timeout is left for the next time.
      def wait(timeout)
        woken = @wake.pop(timeout: timeout)
        @wake.clear if woken
        woken
      end

      # Gives the time to do it again to the first argument, even if it fails
      def backing_off(schedule)
        started = now
        SteamQueue.silence { yield }
      ensure
        schedule.call(now + ((now - started) * BACKOFF).clamp(0, MAX_BACKOFF))
      end

      def now
        ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      end
  end
end
