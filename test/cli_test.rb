require "test_helper"

class CLITest < SteamQueue::TestCase
  CONFIG = <<~YAML
    production:
      polling_interval: 1
      workers:
        - queues: [ default, mailers ]
          threads: 5
          processes: <%= 1 + 1 %>
        - queues: llm
          fibers: 100
          polling_interval: 0.5
  YAML

  setup do
    @directory = Dir.mktmpdir
    FileUtils.mkdir(File.join(@directory, "config"))
  end

  teardown { FileUtils.rm_rf(@directory) }

  def write(path, content) = File.write(File.join(@directory, path), content)

  def workers(*argv, env: "production")
    Dir.chdir(@directory) { SteamQueue::CLI.workers(argv, env) }.map { |options| options.except(:recurring) }
  end

  test "runs a single worker without a file" do
    assert_equal [ {} ], workers
    assert_equal [ { queues: %w[ a b ], threads: 3 } ], workers("-q", "a,b", "-t", "3")
  end

  test "reads the workers for the environment" do
    write "config/queue.yml", CONFIG
    threads = { polling_interval: 1, queues: %w[ default mailers ], threads: 5 }
    assert_equal [ threads, threads, { polling_interval: 0.5, queues: "llm", fibers: 100 } ], workers
    assert_raises(ArgumentError) { workers(env: "staging") }
  end

  test "worker options ignore the default file, but not an explicit one" do
    write "config/queue.yml", CONFIG
    assert_equal [ { threads: 3 } ], workers("--threads", "3")
    assert_raises(ArgumentError) { workers("--threads", "3", "--config", "config/queue.yml") }
  end

  test "every worker gets the recurring jobs" do
    write "config/queue.yml", CONFIG
    write "other.yml", { task: { class: "RecordJob", schedule: "every hour" } }.deep_stringify_keys.to_yaml
    options = Dir.chdir(@directory) { SteamQueue::CLI.workers([ "--recurring", "other.yml" ], "production") }
    assert_equal [ SteamQueue::Recurring ] * 3, options.map { |worker| worker[:recurring].class }
  end
end
