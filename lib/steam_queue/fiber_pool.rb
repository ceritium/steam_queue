module SteamQueue
  # Runs every job in its own fiber, all of them on a single thread.
  class FiberPool < Pool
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
          while block = @work.pop
            task.async(block) { |_, work| run(work) }
          end
        end
      end
  end
end
