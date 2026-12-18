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
        return if raw.nil?
        # Active Record doesn't notice until a query fails, and the next job would get it
        return connection.disconnect! if raw.finished?
        return if raw.transaction_status.in?([ PG::PQTRANS_IDLE, PG::PQTRANS_UNKNOWN ])

        # A query that a Timeout cut off isn't a transaction, but it can be inside of one
        cut_off = raw.transaction_status == PG::PQTRANS_ACTIVE && !connection.transaction_open? && !inside_transaction?(raw)
        connection.disconnect!
        return if cut_off

        Execution.current ? Execution.current.left_open = true : SteamQueue.report(LeftOpen.new("A connection was returned with an open transaction"))
      end

      # For those opened with Active Record, in any database, whose connection isn't given back. Returns whether there was one.
      def discard
        pools = ActiveRecord::Base.connection_handler.each_connection_pool.select { |pool| pool.active_connection?&.transaction_open? }
        pools.each do |pool|
          pool.active_connection?.disconnect!
          pool.release_connection
        end
        pools.any?
      end

      # A job can change the role or the shard of its thread with connecting_to, which has no block
      def reset_roles
        ActiveRecord::Base.connected_to_stack.clear
      end

      private
        def inside_transaction?(raw)
          raw.cancel
          raw.block(1) && raw.discard_results
          raw.transaction_status.in?([ PG::PQTRANS_INTRANS, PG::PQTRANS_INERROR ])
        rescue PG::Error
          false
        end
    end
  end
end
