module SteamQueue
  # Calls the block when there are new jobs in the queues. Uses a connection of its own, outside the pool.
  class Listener
    CHECK_INTERVAL = 10

    def initialize(queues, &on_notify)
      @queues = queues
      @on_notify = on_notify
    end

    def start
      @thread = Thread.new do
        loop do
          listen
        rescue => error
          SteamQueue.report(error)
          sleep 1
        end
      end
      @thread.name = "steam_queue-listener"
    end

    def stop
      @thread&.kill&.join
    end

    private
      def listen
        pool = ActiveRecord::Base.connection_pool
        connection = pool.checkout
        pool.remove(connection)
        connection.execute("LISTEN #{Notifier::CHANNEL}")
        # Something may have been enqueued while it wasn't listening
        @on_notify.call

        loop do
          notified = connection.raw_connection.wait_for_notify(CHECK_INTERVAL) { |_, _, queue| @on_notify.call if listening_to?(queue) }
          connection.execute("SELECT 1") unless notified
        end
      ensure
        connection&.disconnect!
      end

      def listening_to?(queue)
        @queues == [ "*" ] || @queues.include?(queue)
      end
  end
end
