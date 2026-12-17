require "test_helper"
require "digest"
require "rails/generators/test_case"
require "generators/steam_queue/install/install_generator"
require "generators/steam_queue/update/update_generator"

class UpgradeTest < SteamQueue::TestCase
  Functions = SteamQueue::Functions
  DIGESTS = { 1 => "e5b549f915b39e23", 2 => "50dfaae46010032f", 3 => "fce52c5be4daf2dd", 4 => "0673508253090349" }
  CURRENT = Functions::VERSION
  NEXT = CURRENT + 1

  # Rolled back at the end, as the DDL of PostgreSQL is transactional
  def upgrading
    sql = Functions::SQL.sub("steam_queue_in_use(k text) RETURNS TABLE(slots boolean, blocked boolean)", "steam_queue_in_use(k text) RETURNS TABLE(slots boolean, blocked boolean, note text)")
      .sub("(blocked_from_priority, blocked_from_id))\n  FROM steam_queue_keys", "(blocked_from_priority, blocked_from_id)), note\n  FROM steam_queue_keys")
    ActiveRecord::Base.transaction do
      gem_version(NEXT, sql) { yield }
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
      connection.change_table_comment :steam_queue_jobs, "SteamQueue #{NEXT}"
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
    assert_equal [ CURRENT ] * 2, versions
  end

  test "workers don't start until the tables are migrated" do
    upgrading do
      error = assert_raises(Functions::Outdated) { SteamQueue::Worker.new.run }
      assert_match(/at version #{CURRENT}.*needs #{NEXT}.*steam_queue:update/, error.message)
      migrate
      assert_equal [ NEXT ] * 2, versions
      Functions.ensure!
      LimitedJob.perform_later("a")
      assert_equal 1, Job.admit(10)
    end
  end

  test "the first migrations leave the functions to the last one" do
    upgrading do
      Functions.drop
      Functions.install
      assert_equal [ CURRENT, 0 ], versions
    end
  end

  test "workers with the previous version of the gem don't bring back its functions" do
    upgrading do
      migrate
      gem_version(CURRENT) do
        Functions.ensure!
        Functions.install
      end
      assert_equal [ NEXT ] * 2, versions
    end
  end

  test "workers bring back the functions if the migration was rolled back" do
    upgrading do
      migrate
      Job.lease_connection.change_table_comment :steam_queue_jobs, "SteamQueue #{CURRENT}"
      original = Functions::SQL.sub(", note text)", ")").sub(", note\n", "\n")
      gem_version(CURRENT, original) { Functions.ensure! }
      assert_equal [ CURRENT ] * 2, versions
    end
  end

  test "workers install the functions if the database was loaded from schema.rb" do
    ActiveRecord::Base.transaction do
      Functions.drop
      assert_equal [ CURRENT, 0 ], versions
      Functions.ensure!
      assert_equal [ CURRENT ] * 2, versions
      raise ActiveRecord::Rollback
    end
  end

  test "workers with version 1 can claim during a deploy" do
    [ [ "default", 1 ], [ "low", 0 ], [ "other", 0 ] ].each { |queue, priority| RecordJob.set(queue:, priority:).perform_later("a") }
    process_id = SteamQueue::ProcessRecord.register(SecureRandom.uuid)
    claim = ->(queues) { Job.lease_connection.select_rows("SELECT * FROM steam_queue_claim(#{process_id}, ARRAY[#{queues}]::text[], 5, -2147483648, 0, ARRAY[NULL]::bigint[])") }
    rows = claim.("'default', 'low'")
    assert_equal [ 2, 1 ], rows.map(&:first)
    assert_equal 7, rows.first.size
    assert_equal [ 3 ], claim.("'*'").map(&:first)
  end

  test "dead workers are still released if the last migration was rolled back" do
    ActiveRecord::Base.transaction do
      MIGRATIONS.last.new.migrate(:down)
      Job.lease_connection.execute("INSERT INTO steam_queue_processes (instance_id, hostname, pid, last_heartbeat_at) VALUES (gen_random_uuid(), '', 1, now() - interval '1 day')")
      assert Functions.call("steam_queue_reap(60, true)")
      assert_equal 0, Functions.call("count(*) FROM steam_queue_processes")
      raise ActiveRecord::Rollback
    end
  end

  test "the migration can be rolled back" do
    ActiveRecord::Base.transaction do
      MIGRATIONS.reverse_each { |migration| migration.new.migrate(:down) }
      assert_equal 0, Functions.call("count(*) FROM pg_proc WHERE starts_with(proname, 'steam_queue')")
      assert_equal [ 0, 0 ], versions
      MIGRATIONS.each { |migration| migration.new.migrate(:up) }
      assert_equal [ CURRENT ] * 2, versions
      raise ActiveRecord::Rollback
    end
  end
end

class PrefixedTablesTest < SteamQueue::TestCase
  test "the migration fails if the names of the tables have a prefix" do
    ActiveRecord::Base.transaction do
      MIGRATIONS.reverse_each { |migration| migration.new.migrate(:down) }
      ActiveRecord::Base.table_name_prefix = "app_"
      assert_raises(SteamQueue::Functions::Outdated) { MIGRATIONS.first.new.migrate(:up) }
      raise ActiveRecord::Rollback
    end
  ensure
    ActiveRecord::Base.table_name_prefix = ""
  end
end

class GeneratorsTest < Rails::Generators::TestCase
  tests SteamQueue::Generators::UpdateGenerator
  destination File.join(Dir.tmpdir, "steam_queue_generators_#{Process.pid}")
  setup :prepare_destination
  teardown { FileUtils.rm_rf(destination_root) }

  test "installs the migrations and the configuration" do
    FileUtils.mkdir_p File.join(destination_root, "config/environments")
    File.write File.join(destination_root, "config/environments/production.rb"), "Rails.application.configure do\n  config.active_job.queue_adapter = :solid_queue\nend\n"
    silence_stream { SteamQueue::Generators::InstallGenerator.start([], destination_root:) }
    assert_migration "db/migrate/create_steam_queue_tables.rb", /comment: "SteamQueue 1"/
    assert_file "config/environments/production.rb", /\A((?!solid_queue).)*queue_adapter = :steam_queue((?!solid_queue).)*\z/m
  end

  test "updating copies only the migrations that are missing" do
    run_generator
    files = Dir.children(File.join(destination_root, "db/migrate")).sort
    assert_equal MIGRATIONS.map(&:name), files.map { |file| file[/\A\d+_(\w+)/, 1].camelize }
    File.delete File.join(destination_root, "db/migrate", files.last)
    run_generator
    assert_equal files.first, Dir.children(File.join(destination_root, "db/migrate")).min
    assert_equal files.size, Dir.children(File.join(destination_root, "db/migrate")).size
  end

  def silence_stream(&) = capture(:stdout, &)
end
