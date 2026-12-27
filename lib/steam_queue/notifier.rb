module SteamQueue
  # Wakes up idle workers as soon as a job is committed. It's only a hint: workers keep polling, so it can get lost.
  module Notifier
    CHANNEL = "steam_queue"

    @pending = ObjectSpace::WeakKeyMap.new

    class << self
      # Notifies once the transaction is committed, and once per queue. Within it, NOTIFY would hold
      # a lock shared by the whole server while the commit is flushed to disk.
      def notify(queues)
        return if queues.empty?

        transaction = Record.current_transaction
        return deliver(queues) unless transaction.open?
        return @pending[transaction].merge(queues) if @pending.key?(transaction)

        pending = @pending[transaction] = queues.to_set
        transaction.after_commit { deliver(pending) }
      end

      private
        # The jobs are already committed, so failing here would be misleading
        def deliver(queues)
          Functions.call("count(pg_notify(?, queue)) FROM unnest(ARRAY[?]::text[]) queue", CHANNEL, queues.to_a)
        rescue => error
          SteamQueue.report(error)
        end
    end
  end
end
