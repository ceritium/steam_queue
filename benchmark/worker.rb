require_relative "config/environment"

case QUEUE
when "steam_queue" then SteamQueue::CLI.start(ARGV)
when "solid_queue"
  require "solid_queue/cli"
  SolidQueue::Cli.start(ARGV)
when "good_job"
  require "good_job/cli"
  GoodJob::CLI.start(ARGV)
end
