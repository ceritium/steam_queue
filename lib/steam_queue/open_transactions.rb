module SteamQueue
  # A job can leave a transaction open or aborted. Active Record gives its connection to others as it is: a job that
  # finishes there isn't committed, and the worker would stop if it got it.
  module OpenTransactions
    class LeftOpen < StandardError
      def initialize(message = "The job left a transaction open, so it was rolled back") = super
    end

    class << self
      # Checks the connections as they go back to the pool
      def watch
        @watching ||= ActiveRecord::ConnectionAdapters::PostgreSQLAdapter.set_callback(:checkin, :before) { SteamQueue::OpenTransactions.check(self) } || true
      end

      def check(connection)
        # Not raw_connection, which changes the connection's state. This doesn't ask the server.
        raw = connection.instance_variable_get(:@raw_connection)
        return if raw.nil? || raw.finished? || raw.transaction_status.in?([ PG::PQTRANS_IDLE, PG::PQTRANS_UNKNOWN ])

        connection.disconnect!
        Execution.current ? Execution.current.left_open = true : SteamQueue.report(LeftOpen.new("A connection was returned with an open transaction"))
      end

      # For those opened with Active Record, whose connection isn't given back. Returns whether there was one.
      def discard
        pool = ActiveRecord::Base.connection_pool
        return false unless (connection = pool.active_connection?)&.transaction_open?

        connection.disconnect!
        pool.release_connection
        true
      end
    end
  end
end
