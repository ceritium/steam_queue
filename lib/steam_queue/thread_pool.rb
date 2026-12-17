module SteamQueue
  class ThreadPool < Pool
    def start
      size.times { |index| start_thread(index) }
    end

    private
      def start_thread(index)
        @threads[index] = Thread.new do
          Thread.current.name = "steam_queue-#{index}"
          while block = @work.pop
            run(block)
            # A thread that a job killed can go on, if something else is raised while it dies
            break if Thread.current.status == "aborting"
          end
        ensure
          # A job killed it
          start_thread(index) unless @work.closed?
        end
      end
  end
end
