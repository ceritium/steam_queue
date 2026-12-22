require "minitest/test_task"

Minitest::TestTask.create { |t| t.test_globs = [ "test/*_test.rb" ] }
# Apart, as it changes ActiveJob::Base
Minitest::TestTask.create(:test_mission_control) { |t| t.test_globs = [ "test/mission_control/*_test.rb" ] }
task test: :test_mission_control

task default: :test

desc "Repeat the heavier stress test, TIMES times or until it fails, showing its progress"
task :stress do
  times = Integer(ENV.fetch("TIMES", 1))
  env = { "STRESS" => ENV.fetch("STRESS", "1000") }
  times.times do |index|
    warn "== #{index + 1} of #{times}"
    sh env, RbConfig.ruby, "-Ilib:test", "test/stress_test.rb", verbose: false
  end
end
