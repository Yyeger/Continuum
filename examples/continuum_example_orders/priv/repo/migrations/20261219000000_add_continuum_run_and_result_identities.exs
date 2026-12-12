defmodule ContinuumExampleOrders.Repo.Migrations.AddContinuumRunAndResultIdentities do
  use Ecto.Migration

  def up do
    execute(
      "ALTER TABLE continuum_runs ADD COLUMN start_id BYTEA NOT NULL DEFAULT uuid_send(gen_random_uuid())"
    )

    execute("ALTER TABLE continuum_activity_results ADD COLUMN task_id UUID")
  end

  def down do
    execute("ALTER TABLE continuum_activity_results DROP COLUMN task_id")
    execute("ALTER TABLE continuum_runs DROP COLUMN start_id")
  end
end
