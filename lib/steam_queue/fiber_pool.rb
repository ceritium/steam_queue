module SteamQueue
  # Runs every job in its own fiber, all of them on a single thread.
  class FiberPool < Pool
    # Async stops the reactor, and with it the other jobs, if a task raises something that isn't a StandardError
    module Contained
      def async(*, **, &block)
        super do |task, *arguments|
          block.call(task.extend(Contained), *arguments)
        rescue StandardError, Async::Stop
          Kernel.raise
        rescue Exception => error
          # The reactor has its own #raise
          Kernel.raise RuntimeError, "#{error.class}: #{error.message}", error.backtrace
        end
      end
    end

    def start
      require "async"

      unless ActiveSupport::IsolatedExecutionState.isolation_level == :fiber
        raise ArgumentError, "Fiber workers need config.active_support.isolation_level = :fiber, " \
          "or jobs would share their Active Record connection"
      end

      @threads = [ Thread.new { react } ]
      @threads.first.name = "steam_queue-reactor"
    end

    def dead? = super || (@killed && !@work.closed?)

    private
      def run(block)
        super
      ensure
        @killed ||= Pool.killed?
      end

      def react
        Async do |task|
          # The reactor is the parent of the tasks of Fiber.schedule
          [ task, Fiber.scheduler ].each { |parent| parent.extend(Contained) }
          while block = @work.pop
            task.async(block) { |_, work| run(work) }
          end
        end
      rescue Exception => error
        # Joining the thread would raise it again in the worker, which has to release its jobs
        SteamQueue.report(error)
      end
  end
end
