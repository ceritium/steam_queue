require_relative "../update/update_generator"

module SteamQueue
  module Generators
    class InstallGenerator < UpdateGenerator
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
