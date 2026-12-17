module SteamQueue
  class ProcessRecord < Record
    self.table_name = "steam_queue_processes"

    class << self
      # Heartbeats use the database's clock, so hosts with skewed clocks don't prune each other
      def register(instance_id, alive_threshold: nil)
        create!(instance_id: instance_id, alive_threshold: alive_threshold, hostname: Socket.gethostname, pid: ::Process.pid).id
      end

      # Returns the seconds since the previous one, or nil if the process was given up for dead
      def heartbeat(id)
        sql = sanitize_sql([ <<~SQL, id ])
          UPDATE steam_queue_processes p SET last_heartbeat_at = clock_timestamp()
            FROM (SELECT id, last_heartbeat_at FROM steam_queue_processes WHERE id = ? AND last_heartbeat_at > '-infinity' FOR UPDATE) previous
            WHERE p.id = previous.id RETURNING extract(epoch FROM p.last_heartbeat_at - previous.last_heartbeat_at)::float8
        SQL
        with_connection { |connection| connection.uncached { connection.select_value(sql, "SteamQueue Heartbeat") } }
      end

      # Without waiting for a connection of the pool, whose jobs may be using them all
      def heartbeat_outside_pool(id)
        connection = connection_db_config.new_connection
        connection.update("UPDATE #{table_name} SET last_heartbeat_at = clock_timestamp() WHERE id = #{Integer(id)} AND last_heartbeat_at > '-infinity'")
      ensure
        connection&.disconnect!
      end

      def release(id, crashed: false)
        failed Functions.call("steam_queue_release(?, ?, ?)::text", id, crashed, !!SteamQueue.keep_executions_for)
      end

      def reap(alive_threshold)
        failed Functions.call("steam_queue_reap(?::float8, ?)::text", alive_threshold.to_f, !!SteamQueue.keep_executions_for)
      end

      private
        # Whether it did anything
        def failed(ids)
          ids&.scan(/\d+/) { |id| SteamQueue.failed(id.to_i, WorkerDied.new("The worker died 3 times with this job")) }
          !ids.nil?
        end
    end
  end
end
