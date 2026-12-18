require "active_support/lazy_load_hooks"

module SteamQueue
  module ActiveJobExtensions
    # The job being run has its execution, as it can use other fibers and threads
    def deserialize(...)
      super
      @steam_queue_execution = SteamQueue::Execution.current
    end

    def steam_queue_execution # :nodoc:
      @steam_queue_execution if @steam_queue_execution&.running?(self)
    end

    private
      # Active Job handles the error as if it was raised in #perform, but without running any of it
      def _perform_job
        error = steam_queue_execution&.interruption
        error ? raise(error, error.message, []) : super
      end

      # A retry_on for the error of its arguments, even as the cause of another, would repeat the job
      def deserialize_arguments_if_needed
        super
      rescue
        raise unless error = steam_queue_execution&.interruption

        raise error, error.message, [], cause: nil
      end

    # Events of the errors that a job handles with retry_on or discard_on
    { "enqueue_retry.active_job" => :retried, "retry_stopped.active_job" => :discarded, "discard.active_job" => :discarded }.each do |event, outcome|
      ActiveSupport::Notifications.subscribe(event) do |*, payload|
        payload[:job].steam_queue_execution&.handled(outcome, payload[:job], payload[:error])
      end
    end
  end
end

ActiveSupport.on_load(:active_job) { prepend SteamQueue::ActiveJobExtensions }
