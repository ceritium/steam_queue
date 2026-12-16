module SteamQueue
  # Runs each worker in its own process and replaces the ones that die.
  class Supervisor
    WorkerDied = Class.new(StandardError)
    Child = Data.define(:worker, :options, :started_at, :restart_delay)
    Restart = Data.define(:at, :options, :delay)

    MAX_RESTART_DELAY = 30
    # A worker that lasts less than this is restarted with an increasing delay
    STABLE_AFTER = 10
    # What workers need on top of their shutdown timeout
    SHUTDOWN_MARGIN = 10

    def initialize(workers)
      # Fails before forking if any option is wrong
      @shutdown_timeout = workers.map { |options| Worker.new(**options).shutdown_timeout }.max + SHUTDOWN_MARGIN
      @workers = workers
      @children = {}
      @restarts = []
      @wake = Thread::Queue.new
    end

    # Blocks until the process receives TERM or INT
    def run
      %w[ TERM INT ].each { |signal| trap(signal) { @stopping = true; @wake << true } }
      ::Process.setproctitle("steam_queue: supervisor")
      ::Process.warmup

      @workers.each { |options| start(options) }
      until @stopping
        @wake.pop(timeout: 0.5)
        reap
        restart_due unless @stopping
      end
    ensure
      stop_children
    end

    private
      def start(options, restart_delay: 0)
        worker = Worker.new(**options)
        worker.supervisor_pid = ::Process.pid
        pid = fork { run_child(worker) }
        @children[pid] = Child.new(worker:, options:, started_at: now, restart_delay:)
      end

      def run_child(worker)
        %w[ TERM INT ].each { |signal| trap(signal) { worker.stop } }
        # The signal may have arrived before the traps were replaced
        worker.stop if @stopping
        ::Process.setproctitle("steam_queue: #{worker}")
        worker.run
      end

      def reap
        @children.each_key.to_a.each do |pid|
          next unless ::Process.wait(pid, ::Process::WNOHANG)

          status = $?
          child = @children.delete(pid)
          next if @stopping && status.success?

          SteamQueue.report(WorkerDied.new("Worker died (#{child.worker}): #{status}"))
          release(child, crashed: true)
          schedule_restart(child)
        end
      end

      def schedule_restart(child)
        stable = now - child.started_at >= STABLE_AFTER
        delay = stable ? 0 : (child.restart_delay * 2).clamp(1, MAX_RESTART_DELAY)
        @restarts << Restart.new(at: now + delay, options: child.options, delay:)
      end

      def restart_due
        due, @restarts = @restarts.partition { |restart| restart.at <= now }
        due.each { |restart| start(restart.options, restart_delay: restart.delay) }
      end

      def stop_children
        signal_children(:TERM)
        deadline = now + @shutdown_timeout
        while @children.any? && now < deadline
          reap
          sleep 0.05
        end

        signal_children(:KILL)
        @children.each do |pid, child|
          ::Process.wait(pid)
          release(child, crashed: false)
        end
      end

      # If it fails, other workers will do it when they miss its heartbeats
      def release(child, crashed:)
        child.worker.release_dead(crashed:)
      rescue => error
        SteamQueue.report(error)
      end

      def signal_children(signal)
        @children.each_key { |pid| ::Process.kill(signal, pid) }
      end

      def now
        ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      end
  end
end
