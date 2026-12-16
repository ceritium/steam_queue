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

      def stopping?
        !!SteamQueue.stopping
      end
    end
  end
end
