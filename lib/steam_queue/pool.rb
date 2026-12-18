module SteamQueue
  # Runs blocks, up to +size+ at a time. Subclasses decide what runs them.
  class Pool
    # A job killed the thread that runs all of them
    class Died < StandardError; end

    # A thread that a job killed can go on, if something else is raised while it dies
    def self.killed? = Thread.current.status == "aborting"

    attr_reader :size

    def initialize(size, &on_free)
      raise ArgumentError, "Pool size must be a positive integer, got #{size.inspect}" unless size.is_a?(Integer) && size.positive?

      @size = size
      @on_free = on_free
      @busy = 0
      @mutex = Mutex.new
      @work = Thread::Queue.new
      @threads = []
    end

    def start
      raise NotImplementedError
    end

    def available
      @mutex.synchronize { size - @busy }
    end

    def post(&block)
      @mutex.synchronize { @busy += 1 }
      @work << block
    end

    # Stops accepting work; what was already posted still runs
    def close
      @work.close
    end

    # Whether everything finished before the timeout
    def wait(timeout)
      deadline = now + timeout
      @threads.all? { |thread| thread.join([ deadline - now, 0 ].max) }
    end

    def dead?
      !@work.closed? && @threads.any? && @threads.none?(&:alive?)
    end

    def kill
      @threads.each(&:kill)
    end

    private
      def run(block)
        block.call
      rescue Exception => error
        SteamQueue.report(error)
      ensure
        @mutex.synchronize { @busy -= 1 }
        @on_free&.call
      end

      def now
        ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      end
  end
end
