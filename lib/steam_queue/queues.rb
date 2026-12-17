module SteamQueue
  # The queues of a worker, in the order it takes jobs from them. Each one is a name or a pattern with any number of *.
  # Those that start with - are left out.
  class Queues
    def initialize(list)
      @names = Array(list).map { |name| name.to_s.strip }
      raise ArgumentError, "Invalid queues: #{@names.inspect}" if @names.any? { |name| name.in?([ "", "-" ]) || name.include?(",") }

      excluded, included = @names.partition { |name| name.start_with?("-") }
      @excluded = excluded.map { |name| matcher(name.delete_prefix("-")) }
      @entries = {}
      (included.presence || [ "*" ]).each { |name| @entries[name] = matcher(name) unless name_matched?(name) }
    end

    def include?(queue)
      name_matched?(queue) && !excluded?(queue)
    end

    # The names of each entry, among which jobs are taken by priority. "*" is all the queues, also the ones of other entries.
    # The known ones are included even if they have no jobs ready.
    def groups(known = [])
      rest = patterns? ? (Job.queue_names | known).select { |queue| include?(queue) } : []
      groups = @entries.map do |name, matcher|
        matched, rest = rest.partition { |queue| matcher === queue }
        if name.include?("*") && !everything?(name) then matched
        else excluded?(name) ? [] : [ name ]
        end
      end
      groups.reject(&:empty?)
    end

    def to_s = @names.join(",")

    private
      # Whether the names of the queues must be looked for
      def patterns?
        @entries.any? { |name, _| name.include?("*") && !everything?(name) }
      end

      def everything?(name)
        name == "*" && @excluded.empty?
      end

      def name_matched?(name)
        @entries.any? { |_, matcher| matcher === name }
      end

      def excluded?(name)
        @excluded.any? { |matcher| matcher === name }
      end

      def matcher(name)
        name.include?("*") ? /\A#{Regexp.escape(name).gsub("\\*", ".*")}\z/m : name
      end
  end
end
