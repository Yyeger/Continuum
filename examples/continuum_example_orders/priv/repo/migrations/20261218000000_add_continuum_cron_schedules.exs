defmodule ContinuumExampleOrders.Repo.Migrations.AddContinuumCronSchedules do
  use Ecto.Migration

  def up do
    execute("ALTER TABLE continuum_recurring_schedules ADD COLUMN cron_expression TEXT")

    execute(
      "ALTER TABLE continuum_recurring_schedules ADD COLUMN time_zone TEXT NOT NULL DEFAULT 'Etc/UTC'"
    )

    execute("ALTER TABLE continuum_recurring_schedules ADD COLUMN last_error TEXT")
  end

  def down do
    # Prevent old runtimes from treating cron definitions as minute intervals.
    repo().query!("LOCK TABLE continuum_recurring_schedules IN ACCESS EXCLUSIVE MODE")

    if repo().query!(
         "SELECT 1 FROM continuum_recurring_schedules WHERE cron_expression IS NOT NULL LIMIT 1"
       ).rows != [] do
      raise "Cannot remove cron support while calendar definitions exist"
    end

    execute("ALTER TABLE continuum_recurring_schedules DROP COLUMN last_error")
    execute("ALTER TABLE continuum_recurring_schedules DROP COLUMN time_zone")
    execute("ALTER TABLE continuum_recurring_schedules DROP COLUMN cron_expression")
  end
end
