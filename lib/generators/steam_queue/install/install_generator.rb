require "rails/generators"
require "rails/generators/active_record"

module SteamQueue
  module Generators
    class InstallGenerator < Rails::Generators::Base
      include ActiveRecord::Generators::Migration

      source_root File.expand_path("templates", __dir__)

      def create_migration_file
        migration_template "create_steam_queue_tables.rb.tt", "db/migrate/create_steam_queue_tables.rb"
      end

      def configure_adapter
        environment <<~RUBY, env: "production"
          config.active_job.queue_adapter = :steam_queue
          # Jobs are committed with the transaction that enqueues them
          config.active_job.enqueue_after_transaction_commit = false
        RUBY
      end
    end
  end
end
