require "active_support/concern"

module SteamQueue
  # Opt-in rather than included everywhere, because Solid Queue defines the same class method.
  module Concurrency
    extend ActiveSupport::Concern

    Limit = Data.define(:key, :limit)

    def self.validate_limit!(limit)
      return limit if limit.is_a?(Integer) && limit >= 0

      raise ArgumentError, "Concurrency limit must be a non-negative integer, got #{limit.inspect}"
    end

    # With Solid Queue in the Gemfile, its limits_concurrency would be silently ignored
    def self.validate_included!(job_class)
      return if job_class < self || !job_class.respond_to?(:concurrency_on_conflict) || job_class.concurrency_key.nil?

      raise ArgumentError, "The limits_concurrency of #{job_class} is the one of Solid Queue. Add include SteamQueue::Concurrency before it"
    end

    included do
      class_attribute :concurrency_options, instance_accessor: false
    end

    class_methods do
      def limits_concurrency(key:, to: 1)
        self.concurrency_options = { key: key, to: to }
      end

      def concurrency_key_for(value)
        parts = Array(value).map { |part| part.is_a?(ActiveRecord::Base) ? "#{part.class.name}/#{part.id}" : part }
        [ name, *parts ].join("/")
      end
    end

    def serialize
      limit = concurrency_limit
      limit ? super.merge("steam_queue_limit" => [ limit.key, limit.limit ]) : super
    end

    def deserialize(job_data)
      super
      @stored_concurrency_limit = job_data["steam_queue_limit"]&.then { |key, limit| Limit.new(key, limit) }
    end

    # Nil when the job isn't limited, including when its key is nil
    def concurrency_limit
      return unless options = self.class.concurrency_options
      # A retry after a DeserializationError has no arguments to evaluate the options with
      return @stored_concurrency_limit if arguments_serialized?

      value = evaluate_concurrency_option(options[:key])
      return if value.nil?

      Limit.new(self.class.concurrency_key_for(value), Concurrency.validate_limit!(evaluate_concurrency_option(options[:to])))
    end

    private
      def evaluate_concurrency_option(option)
        option.is_a?(Proc) ? instance_exec(*arguments, &option) : option
      end
  end
end
