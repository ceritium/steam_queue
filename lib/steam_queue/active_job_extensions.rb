require "active_support/lazy_load_hooks"

module SteamQueue
  module ActiveJobExtensions
    module Continuable
      def checkpoint!
        steam_queue_checkpoint
        super
      end

      # Active Job has the progress of a step saved when the next one starts, but there can be other code after it
      def step(...)
        StepOutsideTransactions.check! if SteamQueue::Execution.current&.of?(self)
        super.tap { steam_queue_checkpoint }
      end

      private
        def steam_queue_checkpoint
          execution = SteamQueue::Execution.current
          execution.checkpoint(self, advanced: continuation.advanced? || !!continuation.send(:current)&.advanced?) if execution&.of?(self)
        end

        def resume_job(exception)
          execution = SteamQueue::Execution.current
          return super unless execution&.of?(self)

          execution.resumed = true
          super
          raise exception unless successfully_enqueued?

          exception.is_a?(ActiveJob::Continuation::Interrupt) ? execution.handled(:interrupted, nil) : execution.handled(:retried, exception)
        end
    end

    # Active Record forbids saving the progress inside a transaction, which could be rolled back. But by then the cursor has
    # moved, and a retry would skip an item. It doesn't check the end of a step.
    module StepOutsideTransactions
      def self.check!
        return if ActiveRecord.all_open_transactions.none?

        raise ActiveJob::Continuation::CheckpointError, "A step can't run, nor its cursor advance, inside a transaction"
      end

      def set!(...)
        StepOutsideTransactions.check!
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
# Not with the load hook, which runs before there are steps
require "active_job/continuation"
ActiveJob::Continuable.prepend SteamQueue::ActiveJobExtensions::Continuable
ActiveJob::Continuation::Step.prepend SteamQueue::ActiveJobExtensions::StepOutsideTransactions
ActiveJob.singleton_class.prepend SteamQueue::ActiveJobExtensions::BulkEnqueuing
# Rails prepends this one later, and it would put off the jobs before they're checked
ActiveJob::EnqueueAfterTransactionCommit::ActiveJobMethods.prepend SteamQueue::ActiveJobExtensions::BulkEnqueuing
