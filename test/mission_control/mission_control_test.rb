# In a process of its own, as Mission Control changes ActiveJob::Base
ENV["RAILS_ENV"] = "test"
require "rails"
require "action_controller/railtie"
require "active_job/railtie"
require "propshaft"
require "mission_control/jobs"
require "test_helper"

module Dashboard
  class Application < Rails::Application
    config.load_defaults 8.1
    config.root = __dir__
    config.eager_load = false
    config.secret_key_base = "x" * 40
    config.hosts.clear
    config.action_dispatch.show_exceptions = :none
    config.action_controller.allow_forgery_protection = false
    config.logger = Logger.new(ENV["LOG"] ? $stdout : nil)
    config.active_job.queue_adapter = :steam_queue
    config.mission_control.jobs.base_controller_class = "ActionController::Base"
    config.mission_control.jobs.http_basic_auth_enabled = false
    config.mission_control.jobs.filter_arguments = [ "password" ]
    routes.append { mount MissionControl::Jobs::Engine, at: "/jobs" }
  end
end
Dashboard::Application.initialize!

class MissionControlTest < SteamQueue::TestCase
  include ActionDispatch::IntegrationTest::Behavior

  ExecutionRecord = SteamQueue::ExecutionRecord
  ROOT = "/jobs/applications/dashboard"

  class FailingJob < ApplicationJob
    def perform(*) = raise("first line\nsecond line")
  end

  class DiscardedJob < ApplicationJob
    discard_on(ArgumentError)
    def perform = raise(ArgumentError)
  end

  class RetriedJob < ApplicationJob
    retry_on(ArgumentError, wait: 1.hour)
    def perform = raise(ArgumentError)
  end

  class SecretJob < ApplicationJob
    self.log_arguments = false
    def perform(*) = nil
  end

  test "every page, without any job" do
    [ "/queues", "/workers", "/recurring_tasks", *%w[ failed in_progress blocked scheduled finished ].map { |status| "/#{status}/jobs" } ].each { |path| page path }
  end

  test "every page, with jobs in every state" do
    { arriving: "k", ready: nil, blocked: "k", running: nil, failed: nil, scheduled: nil }.each do |state, key|
      insert state, key: key
    end
    { pending: 2, failed: 1, in_progress: 1, blocked: 1, scheduled: 1, finished: 0 }.each do |status, count|
      jobs = ActiveJob.jobs.with_status(status)
      assert_equal [ count, count ], [ jobs.count, jobs.to_a.size ], status
      jobs.each { |job| page "/jobs/#{job.job_id}" }
      page "/#{status}/jobs", "tr.job", count if status != :pending
    end
    page "/queues", "tr.queue", 1
    page "/queues/default", "tr.job", 2
  end

  test "a job in a queue that isn't among the last ones" do
    RecordJob.set(queue: "old", wait: 1.hour).perform_later("a")
    stub(app_adapter, :queues, -> { [] }) { page "/scheduled/jobs", "tr.job", 1 }
  end

  test "a job opened from the page of its queue, whatever its name" do
    %w[ Reports real.time moved ].each { |queue| RecordJob.set(queue: queue).perform_later(queue) }
    Job.where(queue: "moved").update_all(queue: "other")

    %w[ Reports real.time other ].each do |queue|
      page "/queues/#{queue.parameterize}", "tr.job", 1
      page css_select("tr.job a").first["href"].delete_prefix(ROOT)
      assert_select ".tag a", queue
    end
  end

  test "finished jobs" do
    RecordJob.perform_later("a")
    DiscardedJob.perform_later
    RetriedJob.perform_later
    with_worker { wait_until { ExecutionRecord.count == 3 } }

    assert_equal %w[ MissionControlTest::DiscardedJob RecordJob ], ActiveJob.jobs.finished.map(&:job_class_name).sort
    assert_equal 1, ActiveJob.jobs.finished.where(job_class_name: "RecordJob").count
    assert_equal 0, ActiveJob.jobs.finished.where(finished_at: ..1.hour.ago).count
    page "/finished/jobs", "tr.job", 2
    page "/jobs/#{ActiveJob.jobs.finished.first.job_id}"
  end

  test "a failed job, with its error" do
    job = FailingJob.perform_later("a")
    fail_all
    page "/failed/jobs", "tr.job", 1
    page "/jobs/#{job.job_id}"

    error = ActiveJob.jobs.failed.first.last_execution_error
    assert_equal [ "RuntimeError", "first line\nsecond line" ], [ error.error_class, error.message ]
    assert_match "#{File.basename(__FILE__)}:", error.backtrace.first
    assert_in_delta Time.now, ActiveJob.jobs.failed.first.failed_at, 5

    ExecutionRecord.delete_all
    page "/jobs/#{job.job_id}"
  end

  test "errors without a backtrace, or without a message" do
    { "Boom: a\nb" => [ "Boom", "a\nb", 0 ], "Boom: " => [ "Boom", nil, 0 ], "Boom: at x.rb:1\na.rb:1:in 'b'\nc.rb:2" => [ "Boom", "at x.rb:1", 2 ], nil => [ nil, nil, 0 ] }.each do |text, expected|
      insert :failed, error: text
      error = ActiveJob.jobs.failed.first.last_execution_error
      assert_equal expected, [ error.error_class, error.message.presence, error.backtrace.size ]
      page "/failed/jobs"
    end
  end

  test "retrying and discarding a failed job" do
    retried, discarded = Array.new(2) { FailingJob.perform_later }
    fail_all
    post "#{ROOT}/jobs/#{retried.job_id}/retry"
    post "#{ROOT}/jobs/#{discarded.job_id}/discard"
    assert_equal [ [ retried.job_id, "ready", nil ] ], Job.pluck(:active_job_id, :state, :error)

    post "#{ROOT}/jobs/#{retried.job_id}/retry"
    assert_equal "Job with id '#{retried.job_id}' not found", flash[:alert]
  end

  test "retrying and discarding many" do
    3.times { |i| insert :failed, key: ("k" if i.zero?) }
    insert :failed, job_class: "OtherJob"
    post "#{ROOT}/jobs/bulk_retries?filter[job_class_name]=RecordJob"
    assert_equal %w[ arriving ready ready failed ], states
    post "#{ROOT}/jobs/bulk_discards"
    assert_equal %w[ arriving ready ready ], states
  end

  test "a job that changed meanwhile" do
    insert :scheduled
    job = ActiveJob.jobs.scheduled.first
    Job.update_all(state: :running)
    post "#{ROOT}/jobs/#{job.job_id}/discard"
    assert_match "not found", flash[:alert]
    post "#{ROOT}/jobs/#{job.job_id}/retry"
    assert_match "not found", flash[:alert]
    assert_raises(ActiveJob::Errors::JobNotFoundError) { job.dispatch }
    assert_equal %w[ running ], states
  end

  test "running a scheduled job now" do
    job = RecordJob.set(wait: 1.hour).perform_later("a")
    post "#{ROOT}/jobs/#{job.job_id}/dispatch"
    drain
    assert_equal %w[ a ], Event.names
    assert_includes 0..60, ActiveJob.jobs.finished.first.duration
  end

  test "running a blocked job now, without taking the slot of another one" do
    jobs = Array.new(3) { |i| LimitedJob.perform_later("k", 1).tap { Job.admit(10) } }
    post "#{ROOT}/jobs/#{jobs.last.job_id}/dispatch"
    assert_equal %w[ ready blocked ready ], states
    assert_equal 1, Job.ready.where.not(key: nil).count
    drain
    assert_equal 3, Event.count
  end

  test "discarding doesn't leak slots" do
    2.times { LimitedJob.perform_later("k", 1) }
    Job.admit(10)
    RecordJob.perform_later("a")
    ActiveJob.jobs.pending.discard_all
    assert_equal %w[ ready blocked ], states
    ActiveJob.jobs.blocked.discard_all
    ActiveJob.queues[:default].clear
    assert_equal %w[ ready ], states
  end

  test "filters" do
    RecordJob.set(queue: "a").perform_later("\0")
    RecordJob.set(queue: "b").perform_later("record")
    LimitedJob.set(queue: "b").perform_later("k")
    jobs = ActiveJob.jobs.pending
    assert_equal 2, jobs.where(job_class_name: "RecordJob").count
    assert_equal 0, jobs.where(job_class_name: "Record").count
    assert_equal 1, jobs.where(job_class_name: "RecordJob", queue_name: "b").to_a.size
    assert_equal 3, jobs.where(enqueued_at: 1.minute.ago..).count
    assert_equal 0, jobs.where(enqueued_at: ..1.minute.ago).count
    page "/scheduled/jobs?filter[job_class_name]=RecordJob&filter[scheduled_at_start]=2026-01-01&filter[scheduled_at_end]="
    page "/finished/jobs?filter[finished_at_start]=&filter[finished_at_end]=2026-01-01"
  end

  test "pages, and the limit of the count" do
    12.times { insert :failed }
    page "/failed/jobs", "tr.job", 10
    page "/failed/jobs?page=2", "tr.job", 2
    MissionControl::Jobs.internal_query_count_limit = 11
    assert_predicate ActiveJob.jobs.failed.count, :infinite?
    page "/failed/jobs"
  ensure
    MissionControl::Jobs.internal_query_count_limit = 500_000
  end

  test "arguments that aren't shown" do
    RecordJob.set(wait: 1.hour).perform_later({ password: "abc123" })
    secret = SecretJob.set(wait: 1.hour).perform_later("abc123")
    page "/scheduled/jobs", "tr.job", 2
    assert_no_match "abc123", response.body
    ActiveJob.jobs.scheduled.each do |job|
      page "/jobs/#{job.job_id}"
      assert_no_match "abc123", response.body
    end
    assert_equal [], ActiveJob.jobs.find_by_id(secret.job_id).serialized_arguments
  end

  test "workers" do
    id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    dead = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    SteamQueue::ProcessRecord.where(id: dead).update_all("last_heartbeat_at = '-infinity'")
    insert :running, process_id: id
    page "/workers", "tr.worker", 1
    page "/workers/#{id}", "tr.job", 1
    get "#{ROOT}/workers/#{dead}"
    assert_match "not found", flash[:alert]
  end

  test "recurring tasks" do
    SteamQueue::Recurring.from_file("#{__dir__}/config/recurring.yml", "test").sync
    SteamQueue::Recurring.new({ "elsewhere" => { class: "RecordJob", schedule: "* * * * *" } }).sync
    SteamQueue::Recurring::Record.update_all(removed_at: nil)
    page "/recurring_tasks", "tr.recurring_task", 2
    assert_match "RecordJob", response.body
    page "/recurring_tasks/elsewhere"
    with_keywords = SteamQueue::Recurring.new({ "report" => { class: "RecordJob", args: [ 42, { format: "pdf" } ], schedule: "* * * * *" } })
    assert_equal [ "monthly" ], app_adapter.find_recurring_task("report")[:arguments]
    stub(SteamQueue::Recurring, :from_file, ->(*) { with_keywords }) { assert_equal [ 42, { format: "pdf" } ], app_adapter.find_recurring_task("report")[:arguments] }

    put "#{ROOT}/recurring_tasks/report"
    assert_equal "Enqueued recurring task report", flash[:notice]
    assert_equal [ "reports", [ "monthly" ] ], [ Job.last.queue, Job.last.payload["arguments"] ]
    page "/recurring_tasks/report", "tr.job", 1
    drain
    page "/recurring_tasks/report", "tr.job", 1

    put "#{ROOT}/recurring_tasks/elsewhere"
    assert_match "Something went wrong", flash[:alert]
    ExecutionRecord.delete_all
    page "/recurring_tasks/report", "tr.job", 0
  end

  private
    def app_adapter = MissionControl::Jobs.applications.first.servers.first.queue_adapter

    def page(path, selector = nil, count = nil)
      get "#{ROOT}#{path}"
      assert_equal 200, response.status, -> { "#{path}: #{flash[:alert]} #{response.body[/<h1.*?<\/h2>/m]}" }
      assert_select selector, count if selector
    end

    def fail_all = with_worker { wait_until { Job.where.not(state: :failed).none? } }

    def insert(state, job_class: "RecordJob", **attributes)
      id = SecureRandom.uuid
      payload = { job_class: job_class, job_id: id, queue_name: "default", arguments: [ "a" ], executions: 0, enqueued_at: Time.now.utc.iso8601(9) }
      Job.insert!({ state: state, queue: "default", active_job_id: id, payload: payload, run_at: (1.hour.from_now if state == :scheduled),
        started_at: (Time.now if state.in?(%i[ running failed ])), **attributes })
    end
end
