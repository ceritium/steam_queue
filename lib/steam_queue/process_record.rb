module SteamQueue
  class ProcessRecord < ActiveRecord::Base
    self.table_name = "steam_queue_processes"

    class << self
      # Heartbeats use the database's clock, so hosts with skewed clocks don't prune each other
      def register(instance_id)
        create!(instance_id: instance_id, hostname: Socket.gethostname, pid: ::Process.pid).id
      end

      def heartbeat(id)
        where(id: id).where("last_heartbeat_at > '-infinity'").update_all("last_heartbeat_at = clock_timestamp()").positive?
      end

      def release(id, crashed: false, max_crashes: 1)
        Functions.call("steam_queue_release(?, ?, ?, ?)::text", id, crashed, max_crashes, !!SteamQueue.keep_executions_for)
      end

      def reap(alive_threshold, max_crashes)
        Functions.call("steam_queue_reap(?::float8, ?, ?)", alive_threshold.to_f, max_crashes, !!SteamQueue.keep_executions_for)
      end
    end
  end
end
