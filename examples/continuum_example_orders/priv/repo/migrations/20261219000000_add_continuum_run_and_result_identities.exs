defmodule ContinuumExampleOrders.Repo.Migrations.AddContinuumRunAndResultIdentities do
  use Ecto.Migration

  def up do
    execute(
      "ALTER TABLE continuum_runs ADD COLUMN start_id BYTEA NOT NULL DEFAULT uuid_send(gen_random_uuid())"
    )

    execute("ALTER TABLE continuum_activity_results ADD COLUMN task_id UUID")

    # Transfer legacy child ownership only along verified continuation links.
    execute("""
    WITH RECURSIVE lineage AS (
      SELECT r.id, r.continued_from_run_id, r.correlation_id, r.namespace, r.id AS tip
      FROM continuum_runs r
      WHERE r.continued_from_run_id IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM continuum_runs n WHERE n.continued_from_run_id = r.id
        )
      UNION
      SELECT p.id, p.continued_from_run_id, p.correlation_id, p.namespace, n.tip
      FROM continuum_runs p
      JOIN lineage n ON p.id = n.continued_from_run_id
        AND p.correlation_id = n.correlation_id AND p.namespace = n.namespace
      WHERE p.state = 'completed'
    ), owners AS (
      SELECT id, namespace, tip, count(*) OVER (PARTITION BY id) AS tip_count
      FROM lineage WHERE id <> tip
    )
    UPDATE continuum_runs AS child SET parent_run_id = owners.tip
    FROM owners
    WHERE child.parent_run_id = owners.id AND child.namespace = owners.namespace
      AND owners.tip_count = 1
    """)
  end

  def down do
    execute("ALTER TABLE continuum_activity_results DROP COLUMN task_id")
    execute("ALTER TABLE continuum_runs DROP COLUMN start_id")
  end
end
