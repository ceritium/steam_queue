require "rails/generators"
require "rails/generators/active_record"

module SteamQueue
  module Generators
    # Copies the migrations that the app doesn't have yet
    class UpdateGenerator < Rails::Generators::Base
      include ActiveRecord::Generators::Migration

      def self.source_root = File.expand_path("../migrations", __dir__)

      def copy_migrations
        Dir.children(self.class.source_root).sort.each do |template|
          name = template[/\A\d+_(\w+)\.rb\.tt\z/, 1]
          next if self.class.migration_exists?(db_migrate_path, name)

          migration_template template, File.join(db_migrate_path, "#{name}.rb")
        end
      end
    end
  end
end
