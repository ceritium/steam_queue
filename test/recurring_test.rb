require "test_helper"

class RecurringTest < SteamQueue::TestCase
  Record = SteamQueue::Recurring::Record

  class KeywordsJob < ApplicationJob
    def perform(list, name:) = Event.create!(name: "#{list.inspect} #{name}")
  end

  def recurring(schedule: "0 3 * * *", **options)
    SteamQueue::Recurring.new("task" => { "class" => "RecordJob", "args" => "a", "schedule" => schedule, **options.stringify_keys })
  end

  def reported(&)
    [].tap { |errors| stub(SteamQueue, :report, ->(error) { errors << error }, &) }
  end

  def miss_runs = Record.update_all("next_run_at = now() - interval '3 days'")

  test "a run missed while every worker was down is enqueued once when one comes back" do
    with_worker(recurring: recurring) { wait_until { Record.any? } and sleep 0.1 }
    assert_empty Event.names
    miss_runs

    with_worker(recurring: recurring) { wait_until { Event.any? } and sleep 1.2 }
    assert_equal %w[ a ], Event.names
    assert_operator Record.first.next_run_at, :>, Time.now
  end

  test "each run is enqueued once with many workers" do
    tasks = Array.new(8) { recurring }
    tasks.each(&:sync)
    5.times do
      miss_runs
      tasks.map { |task| Thread.new { task.enqueue_due } }.each(&:join)
    end
    assert_equal 5, Job.count
  end

  test "the next run isn't advanced if the job can't be enqueued, and doesn't affect other tasks" do
    task = SteamQueue::Recurring.new(
      bad: { class: "LimitedJob", args: [ "a", -1 ], schedule: "every hour" }, good: { class: "RecordJob", args: "a", schedule: "every hour" }
    )
    task.sync
    miss_runs
    task.enqueue_due
    assert_equal 1, Job.count
    assert_operator Record.find("bad").next_run_at, :<, Time.now
  end

  test "changing the schedule recalculates the next run" do
    recurring.sync
    miss_runs
    recurring(schedule: "0 4 * * *").sync
    assert_operator Record.first.next_run_at, :>, Time.now
  end

  test "a schedule set by a worker that's gone doesn't stop the task" do
    old = recurring.tap(&:sync)
    recurring(schedule: "0 4 * * *").sync
    Record.update_all("next_run_at = now() - interval '30 seconds'")
    old.enqueue_due
    assert_equal 0, Job.count

    miss_runs
    old.enqueue_due
    assert_equal 1, Job.count
    assert_equal "0 4 * * *", Record.first.schedule
    assert_equal 4, Record.first.next_run_at.utc.hour
  end

  test "schedules use the application's time zone unless they have their own" do
    Time.use_zone("Asia/Tokyo") do
      recurring.sync
      assert_equal 3, Record.first.next_run_at.in_time_zone("Asia/Tokyo").hour
      recurring(schedule: "0 3 * * * Europe/Madrid").sync
      assert_equal 3, Record.first.next_run_at.in_time_zone("Europe/Madrid").hour
    end
  end

  test "the time zone of the environment doesn't replace the application's" do
    original, ENV["TZ"] = ENV["TZ"], "Asia/Tokyo"
    Time.use_zone("Europe/Madrid") { assert_equal Time.utc(2026, 7, 15, 2), recurring.send(:next_time, "every day at 4am", Time.utc(2026, 7, 15)) }
  ensure
    ENV["TZ"] = original
  end

  test "a schedule can be a block of YAML" do
    recurring(schedule: "0 3 * * *\n").tap(&:sync).tap { miss_runs }.enqueue_due
    assert_equal 1, Job.count
  end

  test "passes arguments, queue and priority" do
    recurring(class: "RecurringTest::KeywordsJob", args: [ [ 1, 2 ], { "name" => "x" } ], queue: "low", priority: 7).tap(&:sync).tap { miss_runs }.enqueue_due
    assert_equal [ [ "low", 7 ] ], Job.pluck(:queue, :priority)
    drain
    assert_equal [ "[1, 2] x" ], Event.names
  end

  test "rejects invalid tasks" do
    assert_raises(ArgumentError) { recurring(schedule: "whenever") }
    assert_raises(ArgumentError) { recurring(class: "Missing") }
    # Several crons, and random times
    [ "every day at 8:15am and 5:30pm", "0 0~5 * * *" ].each { |schedule| assert_raises(ArgumentError, schedule) { recurring(schedule:) } }
    [ "every day at 9am and 5pm", "every 15 minutes starting at minute 5", "every 90 minutes", "every 2 hours Europe/Madrid", "@daily" ].each { |schedule| recurring(schedule:) }
  end

  test "a task that can't be enqueued doesn't keep the worker from starting" do
    tasks = ->(schedule) do
      SteamQueue::Recurring.new(bad: { class: "LimitedJob", args: [ "a", -1 ], schedule: }, good: { class: "RecordJob", args: "a", schedule: })
    end
    tasks.("every hour").sync
    miss_runs
    tasks.("every day").sync
    assert_equal 1, Job.count
    assert_equal "every day", Record.find("good").schedule
  end

  test "a file without environments fails if a task has no schedule" do
    Tempfile.create([ "recurring", ".yml" ]) do |file|
      file.write({ "a" => { "class" => "RecordJob", "schedule" => "every hour" }, "b" => { "class" => "RecordJob", "cron" => "0 0 * * *" } }.to_yaml)
      file.flush
      assert_raises(ArgumentError) { SteamQueue::Recurring.from_file(file.path, "production") }
    end
  end

  test "reads tasks for the environment" do
    tasks = { "task" => { "class" => "RecordJob", "schedule" => "every hour" } }
    { { "production" => tasks } => 0, { "test" => tasks } => 1, tasks => 1 }.each do |config, count|
      Tempfile.create([ "recurring", ".yml" ]) do |file|
        file.write(config.to_yaml)
        file.flush
        Record.delete_all
        SteamQueue::Recurring.from_file(file.path, "test").sync
        assert_equal count, Record.count
      end
    end
  end

  test "a task that couldn't be saved is tried again" do
    tasks = recurring
    stub(Record, :create_or_find_by!, ->(**) { raise ActiveRecord::ConnectionFailed }) { tasks.sync }
    tasks.enqueue_due
    assert_equal 0, Record.count
    tasks.instance_variable_set(:@next_sync, 0)
    tasks.enqueue_due
    assert_equal 1, Record.count
  end

  test "a task that was removed waits for its next run when it's back" do
    { "others remain" => { "other" => { "class" => "RecordJob", "args" => "b", "schedule" => "0 3 * * *" } }, "none remain" => {} }.each do |name, rest|
      recurring.sync
      SteamQueue::Recurring.new(rest).sync
      assert Record.find("task").removed_at, name
      miss_runs

      reports = reported { recurring.tap(&:sync).enqueue_due }
      assert_equal 0, Job.count, name
      assert_nil Record.find("task").removed_at, name
      assert_operator Record.find("task").next_run_at, :>, Time.now, name
      assert_match(/\AThe run of the recurring task task at .* was skipped, as the task was removed at/, reports.sole.message, name)
      Record.delete_all
    end
  end

  test "a task that's back before its next run doesn't miss any" do
    recurring.sync
    SteamQueue::Recurring.new({}).sync
    assert_empty reported { recurring.sync }
    assert_nil Record.first.removed_at
  end

  test "a worker without a configuration doesn't remove the tasks of the others" do
    recurring.sync
    with_worker { wait_until { SteamQueue::ProcessRecord.any? } }
    assert_nil Record.first.removed_at
  end

  test "a worker with the previous configuration that starts during a deploy doesn't stop a new task" do
    tasks = recurring.tap(&:sync)
    SteamQueue::Recurring.new({}).sync
    Record.update_all("next_run_at = now()")
    assert_empty reported { tasks.enqueue_due }
    assert_equal 1, Job.count
    assert_nil Record.first.removed_at
  end

  test "reports the runs that are enqueued late" do
    tasks = recurring.tap(&:sync)
    Record.update_all("next_run_at = now() - interval '4 minutes'")
    assert_empty reported { tasks.enqueue_due }

    assert_empty Record.overdue

    miss_runs
    assert_equal 1, Record.overdue.count
    run_at = Record.first.next_run_at
    missed = reported { tasks.enqueue_due }.sole
    assert_equal [ SteamQueue::Recurring::MissedRun, "task", run_at ], [ missed.class, missed.key, missed.run_at ]
    assert_match(/was enqueued at/, missed.message)
    miss_runs
    assert_equal 1, reported { recurring(schedule: "0 4 * * *").sync }.size
    assert_equal 3, Job.count
  end

  class FailingJob < ApplicationJob
    def perform = raise("boom\nat line 2")
  end

  test "each run is linked to its job" do
    recurring.tap(&:sync).tap { miss_runs }.enqueue_due
    run = Record.first.runs.sole
    assert_equal [ Job.sole, "ready" ], [ run.job, run.status ]
    assert_in_delta 3.days.ago, run.run_at, 60
    drain
    assert_equal [ nil, "succeeded" ], [ run.job, run.status ]

    recurring(class: "RecurringTest::FailingJob", args: []).tap(&:sync).tap { miss_runs }.enqueue_due
    drain
    run = Record.first.runs.first
    assert_equal "failed", run.status
    assert_match(/boom/, run.error)
    SteamQueue::ExecutionRecord.delete_all
    assert_equal [ "failed", nil ], Record.first.runs.map(&:status)
  end

  test "the last runs of each task are kept" do
    silence_constant(SteamQueue::Recurring::Run, :KEPT, 3) do
      tasks = SteamQueue::Recurring.new(%w[ a b ].index_with { { class: "RecordJob", args: "a", schedule: "every hour" } }).tap(&:sync)
      Record.where(key: "b").update_all("next_run_at = now()")
      tasks.enqueue_due
      5.times { Record.where(key: "a").update_all("next_run_at = now()"); tasks.enqueue_due }
      assert_equal [ [ 6, 5, 4 ], [ 1 ] ], %w[ a b ].map { |key| Record.find(key).runs.ids }
    end
  end

  class AbortedJob < ApplicationJob
    before_enqueue { throw :abort }
    def perform = nil
  end

  test "a run whose job isn't enqueued isn't recorded" do
    recurring(class: "RecurringTest::AbortedJob", args: []).tap(&:sync).tap { miss_runs }.enqueue_due
    assert_operator Record.first.next_run_at, :>, Time.now
    assert_empty Record.first.runs
  end

  test "shows the tasks and their runs" do
    assert_match(/no recurring tasks/, shown)
    recurring(class: "RecurringTest::FailingJob", args: []).tap(&:sync).tap { miss_runs }.enqueue_due
    drain
    assert_match(/\ATASK +SCHEDULE +NEXT RUN +LAST RUN +STATUS\ntask +0 3 \* \* \* +20\S+ 03:00:00 \S+ +20.* failed\n\z/, shown)
    assert_match(/\ARUN +ENQUEUED +STATUS +ERROR\n20\S+ \S+ \S+ +20\S+ \S+ \S+ +failed +RuntimeError: boom\n\z/, shown("task"))
    assert_match(/no recurring task other/, shown("other"))

    Job.failed.delete_all
    SteamQueue::ExecutionRecord.delete_all
    miss_runs
    assert_match(/overdue since 20.* finished$/, shown)
    SteamQueue::Recurring.new({}).sync
    assert_match(/removed at 20/, shown)
  end

  def shown(*arguments) = capture_io { SteamQueue::CLI.start([ "recurring", *arguments ], env: "test") }.first

  def silence_constant(owner, name, value)
    original = owner.const_get(name)
    silence_warnings { owner.const_set(name, value) }
    yield
  ensure
    silence_warnings { owner.const_set(name, original) }
  end

  test "a file can have templates next to the environments" do
    template = { "class" => "RecordJob", "queue" => "low" }
    Tempfile.create([ "recurring", ".yml" ]) do |file|
      file.write({ "report" => template, "production" => { "daily" => { **template, "schedule" => "every day" } } }.to_yaml)
      file.flush
      { "production" => 1, "test" => 0 }.each do |env, count|
        SteamQueue::Recurring.from_file(file.path, env).sync
        assert_equal count, Record.count
        Record.delete_all
      end
    end
  end
end
