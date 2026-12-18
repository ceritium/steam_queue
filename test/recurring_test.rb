require "test_helper"

class RecurringTest < SteamQueue::TestCase
  Record = SteamQueue::Recurring::Record

  class KeywordsJob < ApplicationJob
    def perform(list, name:) = Event.create!(name: "#{list.inspect} #{name}")
  end

  def recurring(schedule: "0 3 * * *", **options)
    SteamQueue::Recurring.new("task" => { "class" => "RecordJob", "args" => "a", "schedule" => schedule, **options.stringify_keys })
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

  # The runs since a time, if they're enqueued some seconds late
  def runs(schedule, from, count, late: 0)
    time = Time.utc(*from)
    Array.new(count) { (time = recurring.send(:next_time, schedule, time)).utc.strftime("%d %H:%M").tap { time += late } }
  end

  test "a time that the clock repeats is run once, unless the task runs every hour" do
    [ "UTC", "America/New_York", "Europe/Madrid" ].product([ 0, 0.2, 1.2, 600 ]).each do |zone, late|
      Time.use_zone(zone) do
        assert_equal [ "01 05:30", "02 06:30", "03 06:30" ], runs("every day at 1:30am America/New_York", [ 2026, 10, 31, 12 ], 3, late:)
        assert_equal [ "25 00:30", "26 01:30" ], runs("30 2 * * * Europe/Madrid", [ 2026, 10, 24, 12 ], 2, late:)
        assert_equal [ "01 04:00", "01 05:00", "01 06:00", "01 07:00" ], runs("0 * * * * America/New_York", [ 2026, 11, 1, 3, 30 ], 4, late:)
        assert_equal [ "07 07:30", "09 06:30" ], runs("30 2 * * * America/New_York", [ 2026, 3, 7, 0 ], 2, late:)
      end
    end
    # The day of the 5th has no midnight
    assert_equal [ "29 07:00", "05 06:00", "12 06:00" ], runs("every sunday at 3am America/Santiago", [ 2027, 8, 28 ], 3)
    assert_equal [ "05 04:00", "05 04:30" ], runs("*/30 * * * 0 America/Santiago", [ 2027, 9, 4 ], 2)
    # The 1st has two
    assert_equal [ "01 04:00", "01 05:00" ], runs("0 0 1 * * America/Havana", [ 2026, 10, 15 ], 2)
    # With the same time in UTC as the run in its zone
    assert_equal [ "01 07:00" ], runs("0 2 * * * America/New_York", [ 2026, 11, 1, 2 ], 1)
  end

  test "the time zone of the environment doesn't replace the application's" do
    original, ENV["TZ"] = ENV["TZ"], "Asia/Tokyo"
    Time.use_zone("Europe/Madrid") { assert_equal [ "15 02:00" ], runs("every day at 4am", [ 2026, 7, 15 ], 1) }
  ensure
    ENV["TZ"] = original
  end

  test "a next run given while the database's clock was ahead is corrected" do
    recurring(schedule: "0 3 * * *").sync
    second = SteamQueue::Recurring::Record.sole.next_run_at + 1.day
    # The first one may have just run
    SteamQueue::Recurring::Record.update_all(next_run_at: second)
    recurring(schedule: "0 3 * * *").sync
    assert_equal second, SteamQueue::Recurring::Record.sole.next_run_at
    SteamQueue::Recurring::Record.update_all(next_run_at: second + 10.days)
    recurring(schedule: "0 3 * * *").sync
    assert_operator SteamQueue::Recurring::Record.sole.next_run_at, :<, second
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
    # Fugit would run these at other times
    [ "every day at 8:15am and 5:30pm", "every 90 minutes", "every 36 hours", "every 45 minutes", "every 10 days", "every 5 months",
      "every 18 months", "every 2 hours and 30 minutes", "every  90 minutes", "at 5pm every 2 days", "0 0~5 * * *", "every 2 hours from 8am to 6pm", "from 8am to 6pm every 2 hours",
      "every 2 hours from 8am to 6pm Europe/Madrid" ].each do |schedule|
      assert_raises(ArgumentError, schedule) { recurring(schedule:) }
    end
    [ "every day at 9am and 5pm", "every 30 minutes", "every 1 day", "every 3 months", "*/10 * * * *", "every 15 minutes from monday to friday", "every 2 hours Europe/Madrid",
      "every 1 hour from 8am to 6pm", "every 30 minutes from 8am to 6pm", "every 15th of the month", "@daily" ].each { |schedule| recurring(schedule:) }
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
