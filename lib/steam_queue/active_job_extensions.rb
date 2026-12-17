require "active_support/lazy_load_hooks"

module SteamQueue
  module ActiveJobExtensions
    module Continuable
      def checkpoint!
        steam_queue_checkpoint
        super
      end

      # Active Job has the progress of a step saved when the next one starts, but there can be other code after it. Not inside a
      # transaction of another database, which could still be rolled back.
      def step(...)
        super.tap { steam_queue_checkpoint if (ActiveRecord.all_open_transactions - [ SteamQueue::Job.with_connection(&:current_transaction) ]).empty? }
      end

      private
        def steam_queue_checkpoint
          SteamQueue::Execution.current&.then { |execution| execution.checkpoint(self) if execution.of?(self) }
        end

        # Active Job resumes a job that fails after advancing. If that was rolled back it would fail forever.
        def resume_job(exception)
          execution = SteamQueue::Execution.current
          # And if the job runs in a transaction, resuming it would commit what it did since it advanced, and then do it again.
          raise exception if exception.is_a?(StandardError) && execution&.of?(self) && (ActiveRecord.all_open_transactions.any? || !execution.advanced?)

          execution.resumed = true if execution&.of?(self)
          super
          return unless execution&.of?(self)
          raise exception unless successfully_enqueued?

          exception.is_a?(ActiveJob::Continuation::Interrupt) ? execution.handled(:interrupted, nil) : execution.handled(:retried, exception)
        end
    end

    # Active Record forbids advancing inside a transaction, as the progress could be saved without the changes, or the other
    # way around. Here they're committed together, if the transaction is in the database of the queue.
    module TransactionalCheckpoints
      def checkpoint!
        open = ActiveRecord.all_open_transactions
        return super unless open.one? && open.first.equal?(SteamQueue::Job.with_connection(&:current_transaction))

        if (execution = SteamQueue::Execution.current)&.of?(self)
          execution.checkpoint(self)
        elsif self.class.queue_adapter_name == "test"
          # Without a worker nobody knows if it's rolled back, so it can't be resumed
          @steam_queue_unresumable = true
        else
          return super
        end

        interrupt!(reason: :stopping) if queue_adapter.stopping?
      end

      private
        def resume_job(exception)
          raise exception if @steam_queue_unresumable

          super
        end
    end

    # Here Active Job handles the error as if it was raised in #perform, but without running any of it
    module Interruptions
      private
        def _perform_job
          return super unless error = interruption

          resume_interrupted? ? resume_job(error) : raise(error, error.message, [])
        end

        # A retry_on for the error of its arguments, even as the cause of another, would repeat the job
        def deserialize_arguments_if_needed
          super
        rescue
          error = interruption
          raise if error.nil? || resume_interrupted?

          raise error, error.message, [], cause: nil
        end

        def interruption
          execution = SteamQueue::Execution.current
          execution.interruption if execution&.of?(self)
        end

        # What Active Job does with any other error
        def resume_interrupted?
          SteamQueue::Execution.current.interrupted_after_advancing? && is_a?(ActiveJob::Continuable) && resume_errors_after_advancing?
        end
    end

    # A deferred job would be enqueued when the batch is already closed
    module Enqueuing
      def self.validate!(active_job)
        return unless active_job.class.enqueue_after_transaction_commit && SteamQueue::Batch.open
        return unless active_job.class.queue_adapter.is_a?(ActiveJob::QueueAdapters::SteamQueueAdapter)

        raise ArgumentError, "#{active_job.class} can't join a batch with enqueue_after_transaction_commit = true"
      end

      def enqueue(...)
        Enqueuing.validate!(self)
        super
      end
    end

    module BulkEnqueuing
      def perform_all_later(*jobs)
        jobs.flatten.each { |job| Enqueuing.validate!(job) }
        super
      end
    end

    # Events of the errors that a job handles with retry_on or discard_on
    HANDLED = { "enqueue_retry.active_job" => :retried, "retry_stopped.active_job" => :discarded, "discard.active_job" => :discarded }

    HANDLED.each do |event, outcome|
      ActiveSupport::Notifications.subscribe(event) do |*, payload|
        execution = SteamQueue::Execution.current
        next unless execution&.of?(payload[:job])

        # A callback of the job can abort the retry, and the job would be lost
        if outcome == :retried && !payload[:job].successfully_enqueued?
          execution.handled(:failed, payload[:error] || ActiveJob::EnqueueError.new("A callback of the job aborted its retry"))
        else
          execution.handled(outcome, payload[:error])
        end
      end
    end
  end
end

ActiveSupport.on_load(:active_job) do
  prepend SteamQueue::ActiveJobExtensions::Enqueuing
  prepend SteamQueue::ActiveJobExtensions::Interruptions
end
ActiveSupport.on_load(:active_job_continuable) { prepend SteamQueue::ActiveJobExtensions::Continuable }
# Rails prepends this one later, so it runs before ours
require "active_record/railties/job_checkpoints"
ActiveRecord::Railties::JobCheckpoints.prepend SteamQueue::ActiveJobExtensions::TransactionalCheckpoints
ActiveJob.singleton_class.prepend SteamQueue::ActiveJobExtensions::BulkEnqueuing
# Rails prepends this one later, and it would put off the jobs before they're checked
ActiveJob::EnqueueAfterTransactionCommit::ActiveJobMethods.prepend SteamQueue::ActiveJobExtensions::BulkEnqueuing
