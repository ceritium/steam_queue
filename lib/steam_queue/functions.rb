module SteamQueue
  # The tables and the functions have the same version, kept in a comment on each. The migrations of the gem set the one of
  # the tables, and schema.rb dumps it.
  module Functions
    class Outdated < StandardError; end

    VERSION = 5
    SQL = File.read(File.expand_path("functions.sql", __dir__))

    class << self
      # schema.rb doesn't dump functions, so a database loaded from it doesn't have them.
      # If the tables are newer they're left alone: during a deploy there are workers with the previous version of the gem.
      def ensure!
        tables, functions = versions
        raise Outdated, <<~MESSAGE.squish if tables < VERSION
          The tables of SteamQueue are at version #{tables}, and this version of the gem needs #{VERSION}.
          Run bin/rails generate steam_queue:update && bin/rails db:migrate
        MESSAGE

        install(replace: false) if outdated?(tables, functions)
      end

      # The first migrations of a new database run before the tables have all that the functions need. The last one installs them.
      def install(replace: true)
        Record.transaction do
          # Concurrent changes of one function fail
          execute "SELECT pg_advisory_xact_lock(hashtext('steam_queue'), 0)"
          tables, functions = versions
          raise Outdated, "Table steam_queue_jobs doesn't exist. SteamQueue doesn't support table_name_prefix nor table_name_suffix" if tables.zero?
          next unless outdated?(tables, functions) || (replace && tables == VERSION)

          drop
          execute SQL
          execute "COMMENT ON FUNCTION steam_queue_admit IS 'SteamQueue #{VERSION}'"
        end
      end

      # CREATE OR REPLACE can't change what a function returns, and leaves the old one if its arguments change.
      # The trigger function has neither, and dropping it would lock the table.
      def drop(except: "steam_queue_reprioritize")
        names = Record.with_connection { |c| c.select_values(<<~SQL) }
          SELECT oid::regprocedure::text FROM pg_proc WHERE proname LIKE 'steam\\_queue\\_%' AND proname <> '#{except}'
            AND pronamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass('steam_queue_jobs'))
        SQL
        execute "DROP FUNCTION #{names.join(", ")}" if names.any?
      end

      def call(function, *binds)
        sql = Record.sanitize_sql([ "SELECT #{function}", *binds ])
        Record.with_connection { |connection| connection.uncached { connection.select_value(sql, "SteamQueue") } }
      end

      private
        # They're newer than the tables if a migration was rolled back
        def outdated?(tables, functions)
          tables == VERSION ? functions != VERSION : tables > VERSION && functions.zero?
        end

        # Of the tables and of the functions, 0 if they don't exist
        def versions
          comments = Record.with_connection { |c| c.uncached { c.select_rows(<<~SQL).first } }
            SELECT obj_description(to_regclass('steam_queue_jobs'), 'pg_class'),
              CASE WHEN EXISTS (SELECT FROM pg_trigger WHERE tgname = 'steam_queue_reprioritize' AND tgrelid = to_regclass('steam_queue_jobs'))
                THEN obj_description(to_regproc('steam_queue_admit'), 'pg_proc') END
          SQL
          comments.map { |comment| comment.to_s[/\ASteamQueue (\d+)\z/, 1].to_i }
        end

        def execute(sql)
          Record.with_connection { |connection| connection.execute(sql) }
        end
    end
  end
end
