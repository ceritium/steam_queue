require "test_helper"
require "digest"
require "rails/generators/test_case"
require "generators/steam_queue/install/install_generator"
require "generators/steam_queue/update/update_generator"

class UpgradeTest < SteamQueue::TestCase
  Functions = SteamQueue::Functions
  DIGESTS = { 1 => "e5b549f915b39e23" }

  # Rolled back at the end, as the DDL of PostgreSQL is transactional
  def upgrading
    sql = Functions::SQL.sub("steam_queue_in_use(k text) RETURNS TABLE(slots boolean, blocked boolean)", "steam_queue_in_use(k text) RETURNS TABLE(slots boolean, blocked boolean, note text)")
      .sub("(blocked_from_priority, blocked_from_id))\n  FROM steam_queue_keys", "(blocked_from_priority, blocked_from_id)), note\n  FROM steam_queue_keys")
    ActiveRecord::Base.transaction do
      gem_version(2, sql) { yield }
      raise ActiveRecord::Rollback
    end
  end

  def gem_version(version, sql = Functions::SQL)
    original = { VERSION: Functions::VERSION, SQL: Functions::SQL }
    change = ->(constants) { constants.each { |name, value| Functions.send(:remove_const, name); Functions.const_set(name, value) } }
    change.(VERSION: version, SQL: sql)
    yield
  ensure
    change.(original)
  end

  def versions = Functions.send(:versions)

  def migrate
    ActiveRecord::Base.with_connection do |connection|
      connection.add_column :steam_queue_keys, :note, :text
      connection.change_table_comment :steam_queue_jobs, "SteamQueue 2"
    end
    Functions.install
  end

  test "each change of the functions has a migration" do
    assert_equal DIGESTS[Functions::VERSION], Digest::SHA256.hexdigest(Functions::SQL)[0, 16], <<~MESSAGE
      Add a migration that changes the comment of steam_queue_jobs and runs SteamQueue::Functions.install, and increase VERSION.
      If that version hasn't been released yet, change only its digest.
    MESSAGE
    migrations = Dir.children(SteamQueue::Generators::UpdateGenerator.source_root)
    assert_equal (1..Functions::VERSION).to_a, migrations.map(&:to_i).sort
  end

  test "new databases have the current version" do
    assert_equal [ Functions::VERSION ] * 2, versions
  end

  test "workers don't start until the tables are migrated" do
    upgrading do
      error = assert_raises(Functions::Outdated) { SteamQueue::Worker.new.run }
      assert_match(/at version 1.*needs 2.*steam_queue:update/, error.message)
      migrate
      assert_equal [ 2, 2 ], versions
      Functions.ensure!
      LimitedJob.perform_later("a")
      assert_equal 1, Job.admit(10)
    end
  end

  test "the first migrations leave the functions to the last one" do
    upgrading do
      Functions.drop
      Functions.install
      assert_equal [ 1, 0 ], versions
    end
  end

  test "workers with the previous version of the gem don't bring back its functions" do
    upgrading do
      migrate
      gem_version(1) do
        Functions.ensure!
        Functions.install
      end
      assert_equal [ 2, 2 ], versions
    end
  end

  test "workers bring back the functions if the migration was rolled back" do
    upgrading do
      migrate
      Job.lease_connection.change_table_comment :steam_queue_jobs, "SteamQueue 1"
      original = Functions::SQL.sub(", note text)", ")").sub(", note\n", "\n")
      gem_version(1, original) { Functions.ensure! }
      assert_equal [ 1, 1 ], versions
    end
  end

  test "workers install the functions if the database was loaded from schema.rb" do
    ActiveRecord::Base.transaction do
      Functions.drop
      assert_equal [ 1, 0 ], versions
      Functions.ensure!
      assert_equal [ 1, 1 ], versions
      raise ActiveRecord::Rollback
    end
  end

  test "the migration can be rolled back" do
    ActiveRecord::Base.transaction do
      CreateSteamQueueTables.new.migrate(:down)
      assert_equal 0, Functions.call("count(*) FROM pg_proc WHERE starts_with(proname, 'steam_queue')")
      assert_equal [ 0, 0 ], versions
      CreateSteamQueueTables.new.migrate(:up)
      assert_equal [ 1, 1 ], versions
      raise ActiveRecord::Rollback
    end
  end
end

class GeneratorsTest < Rails::Generators::TestCase
  tests SteamQueue::Generators::UpdateGenerator
  destination File.join(Dir.tmpdir, "steam_queue_generators_#{Process.pid}")
  setup :prepare_destination
  teardown { FileUtils.rm_rf(destination_root) }

  test "installs the migrations and the configuration" do
    FileUtils.mkdir_p File.join(destination_root, "config/environments")
    File.write File.join(destination_root, "config/environments/production.rb"), "Rails.application.configure do\nend\n"
    silence_stream { SteamQueue::Generators::InstallGenerator.start([], destination_root:) }
    assert_migration "db/migrate/create_steam_queue_tables.rb", /comment: "SteamQueue 1"/
    assert_file "config/environments/production.rb", /queue_adapter = :steam_queue/
  end

  test "updating copies only the migrations that are missing" do
    run_generator
    run_generator
    assert_equal 1, Dir[File.join(destination_root, "db/migrate/*")].size
  end

  def silence_stream(&) = capture(:stdout, &)
end
