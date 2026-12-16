require "concurrent/map"
require "securerandom"

module SteamQueue
  class Worker
    BATCH_SIZE = 500
    DEFAULT_THREADS = 5
    RECURRING_INTERVAL = 1

    attr_reader :process_id, :shutdown_timeout
    attr_writer :supervisor_pid

    def initialize(queues: "*", threads: nil, fibers: nil, polling_interval: 0.1, shutdown_timeout: 25,
                   heartbeat_interval: 10, alive_threshold: 60, max_crashes: 3, recurring: {})
      raise ArgumentError, "Choose either threads or fibers" if threads && fibers
      raise ArgumentError, "alive_threshold must be greater than heartbeat_interval" unless alive_threshold > heartbeat_interval

      @queues = Array(queues).map(&:to_s)
      @queues = [ "*" ] if @queues.include?("*")
      @polling_interval = polling_interval
      @shutdown_timeout = shutdown_timeout
      @heartbeat_interval = heartbeat_interval
      @alive_threshold = alive_threshold
      @max_crashes = max_crashes
      @recurring = recurring.is_a?(Recurring) ? recurring : Recurring.new(recurring)
      @next_recurring = 0

      @instance_id = SecureRandom.uuid
      @wake = Thread::Queue.new
      @running = Concurrent::Map.new
      @pool = (fibers ? FiberPool : ThreadPool).new(fibers || threads || DEFAULT_THREADS) { @wake << true }
    end

    # Blocks until #stop is called, from a signal handler or another thread
    def run
      Functions.ensure!
      @recurring.sync
      @pool.start
      SteamQueue.stopping = false
      register

      tick until @stopping || orphaned?
    ensure
      shutdown if @process_id
    end

    def stop
      @stopping = true
      SteamQueue.stopping = true
      @wake << true
    end

    # For the supervisor, which has a copy of the worker, once the process that ran it is dead
    def release_dead(crashed:)
      ProcessRecord.where(instance_id: @instance_id).ids.each do |id|
        ProcessRecord.release(id, crashed: crashed, max_crashes: @max_crashes)
      end
    end

    def to_s
      "#{@pool.size} #{@pool.class.name.demodulize.delete_suffix("Pool").downcase}s, queues: #{@queues.join(",")}"
    end

    private
      def orphaned?
        @supervisor_pid && ::Process.ppid != @supervisor_pid
      end

      def tick
        maintain if now >= @next_heartbeat
        enqueue_recurring if now >= @next_recurring
        admitted = SteamQueue.silence { Job.admit(BATCH_SIZE) }
        claim
        wait(@polling_interval) if admitted < BATCH_SIZE
      rescue => error
        SteamQueue.report(error)
        wait(1)
      end

      def claim
        capacity = @pool.available
        return if capacity.zero?

        process_id = @process_id
        SteamQueue.silence { Job.claim(process_id, @queues, capacity) }.each do |id, payload|
          @running[[ process_id, id ]] = true
          @pool.post { perform(id, process_id, payload) }
        end
      end

      def perform(id, process_id, payload)
        finish(id, process_id, execute(id, payload))
      ensure
        @running.delete([ process_id, id ])
      end

      # Returns the error, if any, as text
      def execute(id, payload)
        ActiveJob::Base.execute(ActiveSupport::JSON.decode(payload).merge("provider_job_id" => id))
        nil
      rescue Exception => error
        # PostgreSQL rejects invalid UTF-8 and null bytes
        [ "#{error.class}: ".b, error.message.b, "\n".b, Array(error.backtrace).join("\n").b ].join.force_encoding("UTF-8").scrub.delete("\0")
      end

      # Retries for as long as it takes: the job already ran, and nobody else can finish it while this process is alive.
      def finish(id, process_id, error)
        delay = 0.1
        begin
          return if @abandoned

          Job.finish(id, process_id, error)
        rescue => failure
          SteamQueue.report(failure)
          sleep delay
          delay = [ delay * 2, 5 ].min
          retry
        end
      end

      def maintain
        @next_heartbeat = now + @heartbeat_interval

        if ProcessRecord.heartbeat(@process_id)
          release_lost_claims
        else
          # Pruned while alive. Its running jobs were given to others, so they'll finish as no-ops.
          register
        end

        nil while ProcessRecord.reap(@alive_threshold, @max_crashes)
      end

      # Claims that committed but whose response never arrived, e.g. because the connection dropped
      def release_lost_claims
        running_ids = @running.keys.filter_map { |process_id, id| id if process_id == @process_id }
        Job.running.where(process_id: @process_id).where.not(id: running_ids).update_all(state: :ready, process_id: nil)
      end

      def enqueue_recurring
        @next_recurring = now + RECURRING_INTERVAL
        @recurring.enqueue_due
      end

      def register
        @process_id = ProcessRecord.register(@instance_id)
        @next_heartbeat = now + @heartbeat_interval
      end

      def shutdown
        SteamQueue.stopping = true
        @pool.close
        return if drained? && release

        # Jobs must be dead before they're released, or they'd run twice at the same time
        @abandoned = true
        @pool.kill
        release if @pool.wait(5)
      end

      def drained?
        deadline = now + @shutdown_timeout
        loop do
          return true if @pool.wait([ @heartbeat_interval, deadline - now ].min.clamp(0, nil))
          return false if now >= deadline

          begin
            ProcessRecord.heartbeat(@process_id)
          rescue => error
            SteamQueue.report(error)
          end
        end
      end

      def release
        ProcessRecord.release(@process_id)
        true
      end

      def wait(timeout)
        @wake.pop(timeout: timeout)
        @wake.clear
      end

      def now
        ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      end
  end
end
