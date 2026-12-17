module SteamQueue
  module Configuration
    # The options of each worker process. Options next to +workers+ apply to all of them.
    def self.workers_from_file(path, env)
      config = ActiveSupport::ConfigurationFile.parse(path) || {}
      config = config[env] || {} unless config.key?("workers")

      workers = Array(config["workers"]).flat_map do |worker|
        options = config.except("workers").compact.merge(worker.compact).symbolize_keys
        [ options.except(:processes) ] * Integer(options.fetch(:processes, 1))
      end
      workers.presence or raise ArgumentError, "#{path} doesn't have any workers for #{env}"
    end
  end
end
