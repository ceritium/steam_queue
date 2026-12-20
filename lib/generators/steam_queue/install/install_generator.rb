require_relative "../update/update_generator"

module SteamQueue
  module Generators
    class InstallGenerator < UpdateGenerator
      def configure_adapter
        # It would win over ours, which is inserted before
        gsub_file "config/environments/production.rb", /^ *config\.active_job\.queue_adapter *= .*\n/, ""
        environment <<~RUBY, env: "production"
          config.active_job.queue_adapter = :steam_queue
        RUBY
      end

      def enqueue_in_the_transaction
        # Rails ignores config.active_job.enqueue_after_transaction_commit
        initializer "steam_queue.rb", <<~RUBY
          # Jobs are committed with the transaction that enqueues them
          ActiveSupport.on_load(:active_job) { self.enqueue_after_transaction_commit = false }
        RUBY
      end
    end
  end
end
