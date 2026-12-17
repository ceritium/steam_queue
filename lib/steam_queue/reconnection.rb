module SteamQueue
  # Active Record restores the open transaction when it reconnects. But if that fails and it tries again, it forgets the
  # transaction: everything in it is committed query by query, even if it's rolled back later.
  module Reconnection
    def reset_transaction(restore: false)
      previous = @transaction_manager
      super
    rescue StandardError
      @transaction_manager = previous if restore && previous&.restorable?
      raise
    end
  end
end

ActiveSupport.on_load(:active_record_postgresqladapter) { prepend SteamQueue::Reconnection }
