module SteamQueue
  # Active Record restores the open transaction when it reconnects. But if that fails and it tries again, it forgets the
  # transaction: everything in it is committed query by query, even if it's rolled back later.
  module Reconnection
    def reset_transaction(restore: false)
      previous = @transaction_manager
      begun = previous.instance_variable_get(:@stack).select(&:materialized?) if restore && previous
      super
    rescue StandardError
      if begun && previous.restorable?
        @transaction_manager = previous
        # Those whose BEGIN failed, so that it's sent again
        as_begun = ActiveRecord::ConnectionAdapters::Transaction.instance_method(:materialize!)
        begun.reject(&:materialized?).each { |transaction| as_begun.bind_call(transaction) }
      end
      raise
    end

    # If an error of the connection is rescued inside the transaction, Active Record connects again only to commit, and takes
    # everything that was lost for committed.
    def commit_db_transaction
      if @raw_connection.nil? || @raw_connection.transaction_status.in?([ PG::PQTRANS_IDLE, PG::PQTRANS_UNKNOWN ])
        raise ActiveRecord::ConnectionFailed, "The connection was lost inside the transaction"
      end

      super
    end
  end
end

ActiveSupport.on_load(:active_record_postgresqladapter) { prepend SteamQueue::Reconnection }
