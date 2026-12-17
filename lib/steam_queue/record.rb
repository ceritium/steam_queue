module SteamQueue
  # The queue is always in the default shard, where the workers look for jobs, whichever one the app is connected to
  class Record < ActiveRecord::Base
    self.abstract_class = true

    # Active Record writes times without their offset. With default_timezone = :local, PostgreSQL could be in another time zone.
    class Timestamp < ActiveRecord::ConnectionAdapters::PostgreSQLAdapter::OID::TimestampWithTimeZone
      def serialize(value)
        time = super
        time.acts_like?(:time) ? time.getutc.iso8601(6) : time
      end
    end

    class << self
      def current_shard = default_shard
      def current_role = ActiveRecord.writing_role

      # Even if the app is reading from a replica
      def writing(&)
        return yield if ActiveRecord::Base.connected_to_stack.none? { |connected| connected[:role] == ActiveRecord.reading_role }

        ActiveRecord::Base.connected_to(role: ActiveRecord.writing_role, &)
      end
    end
  end
end
