module SteamQueue
  class ThreadPool < Pool
    def start
      @threads = Array.new(size) do |index|
        Thread.new do
          Thread.current.name = "steam_queue-#{index}"
          while block = @work.pop
            run(block)
          end
        end
      end
    end
  end
end
