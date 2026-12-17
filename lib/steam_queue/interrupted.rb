module SteamQueue
  # Raised in a job, instead of running it again, when its last execution was cut off. It may have run in part, so it fails
  # unless it handles the error with retry_on or discard_on.
  # Not a StandardError, so that a generic retry_on StandardError doesn't repeat it.
  class Interrupted < Exception; end

  # The job didn't end before the shutdown timeout
  class WorkerStopped < Interrupted
    def initialize(message = "The worker stopped while running this job") = super
  end

  # The process was killed, or its host disappeared
  class WorkerDied < Interrupted
    def initialize(message = "The worker died while running this job") = super
  end
end
