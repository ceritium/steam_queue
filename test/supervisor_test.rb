require "test_helper"

class SupervisorTest < SteamQueue::TestCase
  ProcessRecord = SteamQueue::ProcessRecord

  class PidJob < ApplicationJob
    def perform(seconds)
      Event.create!(name: Process.pid.to_s)
      sleep seconds
    end
  end

  class RepeatablePidJob < PidJob
    retry_on SteamQueue::WorkerDied, wait: 0
  end

  # Its workers would go on until their jobs end, and then release a process of another test with the same id
  teardown do
    stop(:KILL) if @supervisor
    worker_pids.each { |pid| Process.kill(:KILL, pid) if alive?(pid) }
  end

  def supervise(*workers, &before)
    @supervisor = fork do
      $stderr.reopen(File::NULL)
      before&.call
      SteamQueue::Supervisor.new(workers.map { |options| { polling_interval: 0.02, **options } }).run
    end
  end

  def stop(signal)
    Process.kill(signal, @supervisor)
    Process.wait(@supervisor)
    @supervisor = nil
    $?
  end

  def worker_pids = ProcessRecord.order(:id).pluck(:pid)

  def alive?(pid)
    Process.kill(0, pid)
    true
  rescue Errno::ESRCH
    false
  end

  test "runs each worker in its own process and stops them once their jobs finish" do
    2.times { PidJob.perform_later(0.5) }
    supervise({ threads: 1 }, { fibers: 1 })
    wait_until { Event.count == 2 }
    pids = worker_pids
    assert_equal pids.sort, Event.names.map(&:to_i).sort

    assert stop(:TERM).success?
    assert_empty Job.all
    assert_empty ProcessRecord.all
    assert pids.none? { |pid| alive?(pid) }
  end

  test "replaces a dead worker, and its jobs fail without waiting for the heartbeats" do
    PidJob.perform_later(30)
    supervise({ threads: 1 })
    wait_until { Event.any? }
    dead = worker_pids
    Process.kill(:KILL, *dead)
    wait_until { Job.failed.any? && worker_pids.any? }
    assert_empty dead & worker_pids
    assert_equal 1, Event.count
  end

  test "or runs them again, if they can be repeated" do
    RepeatablePidJob.perform_later(30)
    supervise({ threads: 1 })
    wait_until { Event.any? }
    dead = Event.names.first.to_i
    Process.kill(:KILL, dead)

    wait_until { Event.count == 2 }
    assert_not_equal dead, Event.names.last.to_i
    assert_equal [ Event.names.last.to_i ], worker_pids
  end

  test "kills the workers that don't stop in time, and their jobs fail in the next one" do
    PidJob.perform_later(30)
    supervise({ shutdown_timeout: 0.1 })
    wait_until { Event.any? }
    stop(:TERM)
    assert_equal [ "ready" ], states
    supervise({})
    wait_until { Job.failed.any? }
    assert_match(/WorkerStopped/, Job.sole.error)
    assert_equal 1, Event.count
  end

  test "workers stop if the supervisor dies" do
    supervise({}, {})
    wait_until { worker_pids.size == 2 }
    pids = worker_pids
    stop(:KILL)
    wait_until { pids.none? { |pid| alive?(pid) } }
    assert_empty ProcessRecord.all
  end

  test "waits longer and longer to replace workers that can't start" do
    supervise({}) do
      SteamQueue::Functions.define_singleton_method(:ensure!) do
        Event.create!(name: "boot")
        raise "broken"
      end
    end
    sleep 5
    # At about 0, 1 and 3.5 seconds
    assert_includes 2..3, Event.count
  end

  test "rejects invalid options before forking" do
    assert_raises(ArgumentError) { SteamQueue::Supervisor.new([ { threads: 1 }, { dispatchers: 1 } ]) }
  end
end
