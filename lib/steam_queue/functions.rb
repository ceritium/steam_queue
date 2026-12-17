module SteamQueue
  module Functions
    SQL = File.read(File.expand_path("functions.sql", __dir__))

    class << self
      # schema.rb doesn't dump functions, so a database loaded from it doesn't have them
      def ensure!
        install unless ActiveRecord::Base.with_connection { |c| c.select_value(<<~SQL) }
          SELECT to_regproc('steam_queue_admit') IS NOT NULL AND
            EXISTS (SELECT FROM pg_trigger WHERE tgname = 'steam_queue_reprioritize' AND tgrelid = 'steam_queue_jobs'::regclass)
        SQL
      end

      def install
        ActiveRecord::Base.transaction do
          ActiveRecord::Base.with_connection do |connection|
            # Concurrent CREATE OR REPLACE of one function fails
            connection.execute("SELECT pg_advisory_xact_lock(hashtext('steam_queue'), 0)")
            connection.execute(SQL)
          end
        end
      end

      def call(function, *binds)
        sql = ActiveRecord::Base.sanitize_sql([ "SELECT #{function}", *binds ])
        ActiveRecord::Base.with_connection { |connection| connection.uncached { connection.select_value(sql, "SteamQueue") } }
      end
    end
  end
end
