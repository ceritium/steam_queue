module SteamQueue
  # The queue is always in the default shard of the app, where the workers look for jobs, whichever one it's connected to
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
      # ActiveRecord::Base doesn't know the names of the shards, only the app's own class does
      def current_shard = (ActiveRecord.application_record_class || (defined?(::ApplicationRecord) && ::ApplicationRecord) || ActiveRecord::Base).default_shard

      # Any other role can write, and has the transaction of the app
      def current_role = super == ActiveRecord.reading_role ? ActiveRecord.writing_role : super

      # Even if the app is reading from a replica
      def writing(&)
        return yield if ActiveRecord::Base.connected_to_stack.none? { |connected| connected[:role] == ActiveRecord.reading_role }

        ActiveRecord::Base.connected_to(role: ActiveRecord.writing_role, &)
      end
    end
  end
end
