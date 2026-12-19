require "optparse"

module SteamQueue
  class CLI
    DEFAULT_CONFIG_FILE = "config/queue.yml"
    DEFAULT_RECURRING_FILE = "config/recurring.yml"

    class << self
      def start(argv, env: Rails.env)
        return show_recurring(argv[1]) if argv.first == "recurring"

        workers = workers(argv, env)
        return Supervisor.new(workers).run if workers.many?

        worker = Worker.new(**workers.first)
        %w[ TERM INT ].each { |signal| trap(signal) { worker.stop } }
        worker.run
      end

      # The options of each worker process
      def workers(argv, env)
        files, options = parse(argv).partition { |name, _| name.end_with?("_file") }.map(&:to_h)
        raise ArgumentError, "Choose either --config or the options of a single worker" if files[:config_file] && options.any?

        config_file = files[:config_file] || existing(DEFAULT_CONFIG_FILE) if options.empty?
        recurring_file = files[:recurring_file] || existing(DEFAULT_RECURRING_FILE)
        recurring = Recurring.from_file(recurring_file, env) if recurring_file

        (config_file ? Configuration.workers_from_file(config_file, env) : [ options ]).map { |worker| { recurring:, **worker } }
      end

      private
        def show_recurring(key)
          puts key ? RecurringReport.new.runs(key) : RecurringReport.new.tasks
        end

        def existing(path)
          path if File.exist?(path)
        end

        def parse(argv)
          {}.tap do |options|
            OptionParser.new do |parser|
              parser.banner = "Usage: steam_queue [options]\n       steam_queue recurring [TASK]  Shows the recurring tasks, or the last runs of one"
              parser.separator "\nRuns the workers in a file:"
              parser.on("-c", "--config FILE", "Default: #{DEFAULT_CONFIG_FILE}, if it exists") { |value| options[:config_file] = value }
              parser.separator "\nOr a single worker, ignoring the default file:"
              parser.on("-q", "--queues a,b", Array, "Queues to work on (default: all)") { |value| options[:queues] = value }
              parser.on("-t", "--threads N", Integer, "Run jobs in N threads (default: #{Worker::DEFAULT_THREADS})") { |value| options[:threads] = value }
              parser.on("-f", "--fibers N", Integer, "Run jobs in N fibers of a single thread") { |value| options[:fibers] = value }
              parser.on("--polling-interval SECONDS", Float) { |value| options[:polling_interval] = value }
              parser.on("--shutdown-timeout SECONDS", Float) { |value| options[:shutdown_timeout] = value }
              parser.separator "\nIn both cases:"
              parser.on("-r", "--recurring FILE", "Default: #{DEFAULT_RECURRING_FILE}, if it exists") { |value| options[:recurring_file] = value }
            end.parse!(argv)
          end
        end
    end
  end
end
