module SteamQueue
  # What `steam_queue recurring` prints
  class RecurringReport
    def tasks
      records = Recurring::Record.order(:key).to_a
      return "There are no recurring tasks. Workers save those of their file when they start" if records.empty?

      overdue = Recurring::Record.overdue.pluck(:key)
      table [ "TASK", "SCHEDULE", "NEXT RUN", "LAST RUN", "STATUS" ], records.map { |record|
        next_run = if record.removed_at then "removed at #{time(record.removed_at)}"
        elsif overdue.include?(record.key) then "overdue since #{time(record.next_run_at)}"
        else time(record.next_run_at)
        end
        last = record.runs.first
        [ record.key, record.schedule, next_run, last ? time(last.run_at) : "-", last ? status(last) : "-" ]
      }
    end

    def runs(key)
      record = Recurring::Record.find_by(key: key)
      return "There's no recurring task #{key}" unless record

      table [ "RUN", "ENQUEUED", "STATUS", "ERROR" ], record.runs.map { |run|
        [ time(run.run_at), time(run.created_at), status(run), run.error.to_s.lines.first.to_s.strip.truncate(100) ]
      }
    end

    private
      # Failed jobs are kept, so one without a record finished, unless someone deleted it
      def status(run) = run.status || "finished"

      def time(time) = time.in_time_zone.strftime("%F %T %z")

      def table(header, rows)
        widths = [ header, *rows ].transpose.map { |column| column.map(&:size).max }
        [ header, *rows ].map { |row| row.zip(widths).map { |cell, width| cell.ljust(width) }.join("  ").rstrip }.join("\n")
      end
  end
end
