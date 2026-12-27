require "test_helper"

# Apps with replicas, shards or several databases. They're all the same one here, but with other tables in the shard.
class DatabasesTest < SteamQueue::TestCase
  class RetriedJob < ApplicationJob
    def perform(connection)
      return Event.create!(name: "done") if executions > 1

      ActiveRecord::Base.connected_to(**connection) { retry_job(wait: 0) }
    end
  end

  class OtherRecord < ActiveRecord::Base
    self.abstract_class = true
  end

  class LeakyJob < ApplicationJob
    def perform = OtherRecord.lease_connection.begin_transaction
  end

  setup do
    execute "CREATE SCHEMA shard; CREATE TABLE shard.steam_queue_jobs (LIKE steam_queue_jobs INCLUDING ALL)"
    config = ActiveRecord::Base.connection_db_config.configuration_hash
    @pools = [ [ ActiveRecord::Base, :reading, :default, "public" ], [ ActiveRecord::Base, :writing, :two, "shard" ], [ OtherRecord, :writing, :default, "public" ] ]
    @pools.each do |owner, role, shard, schema|
      database = ActiveRecord::DatabaseConfigurations::HashConfig.new("test", "#{role}_#{shard}", config.merge(schema_search_path: schema))
      ActiveRecord::Base.connection_handler.establish_connection(database, owner_name: owner, role:, shard:)
    end
    OtherRecord.connection_class = true
  end

  teardown do
    @pools.each { |owner, role, shard| ActiveRecord::Base.connection_handler.remove_connection_pool(owner.name, role:, shard:) }
    execute "DROP SCHEMA shard CASCADE"
  end

  def execute(sql) = ActiveRecord::Base.with_connection { |connection| connection.execute(sql) }

  { role: :reading, shard: :two }.each do |name, value|
    test "jobs are enqueued in the database of the workers from another #{name}" do
      ActiveRecord::Base.connected_to(name => value) { RecordJob.perform_later("a") }
      drain
      assert_equal %w[ a ], Event.names
    end

    test "jobs are retried from another #{name}" do
      RetriedJob.perform_later({ name => value })
      drain
      assert_equal %w[ done ], Event.names
      assert_equal %w[ retried succeeded ], SteamQueue::ExecutionRecord.order(:id).pluck(:outcome)
    end
  end

  test "a job that leaves a transaction open in another database fails" do
    LeakyJob.perform_later
    drain
    assert_match(/LeftOpen/, Job.sole.error)
  end

  test "times are right whatever the time zone of Active Record" do
    original = ActiveRecord.default_timezone, ENV["TZ"]
    RecordJob.perform_later("a")
    drain
    ActiveRecord.default_timezone = :local
    ENV["TZ"] = "Asia/Tokyo"
    RecordJob.set(wait: 1.hour).perform_later("a")
    SteamQueue::Recurring.new("task" => { "class" => "RecordJob", "schedule" => "every minute" }).sync
    seconds = ->(column, table) { execute("SELECT extract(epoch FROM #{column} - now()) AS s FROM #{table}").getvalue(0, 0).to_f }
    assert_in_delta 3600, seconds.("run_at", "steam_queue_jobs"), 5
    assert_in_delta 30, seconds.("next_run_at", "steam_queue_recurring"), 31
    [ Job, SteamQueue::ExecutionRecord ].each { |model| assert_equal 1, model.where(created_at: 1.minute.ago..1.minute.from_now).count }
  ensure
    ActiveRecord.default_timezone, ENV["TZ"] = original
  end

  test "jobs join the transaction of the app whatever its role or the name of its shard" do
    config = ActiveRecord::Base.connection_db_config
    [ [ :admin, :default ], [ :writing, :one ] ].each { |role, shard| ActiveRecord::Base.connection_handler.establish_connection(config, owner_name: ActiveRecord::Base, role:, shard:) }
    application_record = Class.new(ActiveRecord::Base) { self.default_shard = :one }
    rolled_back = ->(**connection) do
      ActiveRecord::Base.connected_to(**connection) { ActiveRecord::Base.transaction { RecordJob.perform_later("a"); raise ActiveRecord::Rollback } }
      assert_equal 0, Job.count
    end
    rolled_back.(role: :admin)
    stub(ActiveRecord, :application_record_class, -> { application_record }) { rolled_back.(shard: :one) }
  ensure
    [ [ :admin, :default ], [ :writing, :one ] ].each { |role, shard| ActiveRecord::Base.connection_handler.remove_connection_pool("ActiveRecord::Base", role:, shard:) }
  end
end
