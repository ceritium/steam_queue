module ActiveJob
  module QueueAdapters
    class SteamQueueAdapter < AbstractAdapter
      def enqueue(active_job)
        enqueue_all([ active_job ])
      end

      def enqueue_at(active_job, _timestamp)
        enqueue_all([ active_job ])
      end

      def enqueue_all(active_jobs)
        SteamQueue::Job.enqueue_all(active_jobs)
      end

      # Only for jobs run by a worker, not with perform_now. Rails 8.2 passes the job.
      def stopping?(_active_job = nil)
        !!(SteamQueue.stopping && SteamQueue::Execution.current)
      end
    end
  end
end
