defmodule Mix.Tasks.Continuum.Gen.MigrationTest do
  use ExUnit.Case, async: false

  test "generates the current partitioned events schema" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", ["--repo", "Continuum.Test.Repo"])

      [path] = Path.wildcard("priv/test_repo/migrations/*_create_continuum_tables.exs")
      source = File.read!(path)

      assert {:ok, _ast} = Code.string_to_quoted(source)

      assert source =~
               ~s|add :start_id, :bytea, null: false, default: fragment("uuid_send(gen_random_uuid())")|

      assert source =~
               ~r/create table\(:continuum_activity_results,.*?add :task_id, :uuid\s+add :seq,/s

      assert source =~ "PARTITION BY RANGE (inserted_at)"
      assert source =~ "PRIMARY KEY (run_id, seq, inserted_at)"
      assert source =~ "create_initial_event_partitions()"
      assert source =~ "create_default_event_partition()"
      assert source =~ "PARTITION OF continuum_events DEFAULT"
      assert source =~ "create table(:continuum_activity_results"
      assert source =~ "PRIMARY KEY (activity_module, idempotency_key)"
      assert source =~ ~s(add :queue, :text, null: false, default: "default")
      assert source =~ "add :priority, :integer, null: false, default: 0"
      assert source =~ "continuum_activity_tasks_pickup_idx"
      assert source =~ "(queue, priority DESC, available_at, scheduled_at)"
      assert source =~ "add :trace_context, :bytea"
      assert source =~ "create table(:continuum_snapshots"
      assert source =~ "add :format_version, :smallint, null: false, default: 1"
      assert source =~ "continuum_snapshots_latest_idx"
      assert source =~ "create table(:continuum_workflow_versions"
      assert source =~ "PRIMARY KEY (workflow, version_hash)"
      assert source =~ "add :parent_run_id, :uuid"
      assert source =~ "add :parent_command_id, :bytea"
      assert source =~ "add :correlation_id, :uuid"
      assert source =~ "add :continued_from_run_id, :uuid"
      assert source =~ ~s(add :namespace, :text, null: false, default: "default")
      assert source =~ "add :attributes, :map, null: false, default: %{}"
      assert source =~ "continuum_runs_parent_idx"
      assert source =~ "continuum_runs_correlation_idx"
      assert source =~ "continuum_runs_continued_from_idx"
      assert source =~ "continuum_runs_correlation_completed_idx"
      assert source =~ "continuum_runs_attributes_gin_idx"
      assert source =~ "continuum_runs_namespace_state_idx"
      assert source =~ "continuum_runs_catch_up_idx"
      assert source =~ "add :lease_acquired_at, :utc_datetime_usec"
      assert source =~ "add :lease_heartbeat_at, :utc_datetime_usec"
      assert source =~ "create table(:continuum_health_reviews"
      assert source =~ "PRIMARY KEY (finding_type, subject_id, fingerprint)"
      assert source =~ "add :lineage_id, :uuid"
      assert source =~ "add :parent_task_id,"

      assert source =~
               "references(:continuum_activity_tasks, type: :uuid, on_delete: :nilify_all)"

      assert source =~ "create table(:continuum_activity_attempts"
      assert source =~ "create table(:continuum_activity_operations"
      assert source =~ "create table(:continuum_recurring_schedules"
      assert source =~ "add :cron_expression, :text"
      assert source =~ ~s(add :time_zone, :text, null: false, default: "Etc/UTC")
      assert source =~ "continuum_schedule_occurrence_idx"
    end)
  end

  test "generates the reversible PostgreSQL run and result identity upgrade from 0.11.0" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", [
        "--repo",
        "Continuum.Test.Repo",
        "--from",
        "0.11.0"
      ])

      [path] =
        Path.wildcard("priv/test_repo/migrations/*_add_continuum_run_and_result_identities.exs")

      source = File.read!(path)
      assert {:ok, _ast} = Code.string_to_quoted(source)
      assert source =~ "if repo().__adapter__() == Ecto.Adapters.Postgres"
      assert source =~ "ADD COLUMN start_id BYTEA NOT NULL DEFAULT uuid_send(gen_random_uuid())"
      assert source =~ "ALTER TABLE continuum_activity_results ADD COLUMN task_id UUID"
      assert source =~ "ALTER TABLE continuum_activity_results DROP COLUMN task_id"
      assert source =~ "ALTER TABLE continuum_runs DROP COLUMN start_id"
    end)
  end

  test "generates the recurring schedule upgrade from 0.8.1 with reversible constraints" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", [
        "--repo",
        "Continuum.Test.Repo",
        "--from",
        "0.8.1"
      ])

      [path] = Path.wildcard("priv/test_repo/migrations/*_add_continuum_recurring_schedules.exs")
      source = File.read!(path)
      assert source =~ "create table(:continuum_recurring_schedules"
      assert source =~ "add :cron_expression, :text"
      assert source =~ ~s(add :time_zone, :text, null: false, default: "Etc/UTC")
      assert source =~ "continuum_recurring_contract"
      assert source =~ "continuum_schedule_occurrence_idx"
      assert source =~ "drop table(:continuum_recurring_schedules)"
      assert source =~ "remove :recurring_schedule_id"
      assert {:ok, _ast} = Code.string_to_quoted(source)
    end)
  end

  test "upgrades existing interval definitions without recreating the table" do
    for repo <- [Continuum.Test.Repo, Continuum.Test.SQLiteRepo],
        version <- ["0.8.5", "0.9.0", "0.9.6", "0.10.0"],
        version != "0.8.5" or repo == Continuum.Test.Repo do
      in_tmp(fn ->
        Mix.Task.rerun("continuum.gen.migration", ["--repo", inspect(repo), "--from", version])

        [path] = Path.wildcard("priv/*/migrations/*_add_continuum_cron_schedules.exs")
        source = File.read!(path)
        refute source =~ "create table"
        assert source =~ "ADD COLUMN cron_expression TEXT"
        assert source =~ "ADD COLUMN time_zone TEXT NOT NULL DEFAULT 'Etc/UTC'"
        assert source =~ "ADD COLUMN last_error TEXT"
        assert source =~ "DROP COLUMN cron_expression"
        assert source =~ "Cannot remove cron support"
        assert {:ok, _ast} = Code.string_to_quoted(source)
      end)
    end
  end

  test "generates the complete v0.6.1 to v0.6.2 upgrade" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", [
        "--repo",
        "Continuum.Test.Repo",
        "--from",
        "0.6.1"
      ])

      [path] =
        Path.wildcard("priv/test_repo/migrations/*_upgrade_continuum_v0_6_1_to_v0_6_2.exs")

      source = File.read!(path)

      assert source =~ "add_if_not_exists :cancel_requested_at"
      assert source =~ "add_if_not_exists :error_stacktrace"
      assert source =~ "add_if_not_exists :lease_acquired_at"
      assert source =~ "add_if_not_exists :lease_heartbeat_at"
      assert source =~ "continuum_runs_catch_up_idx"
      assert source =~ "create_if_not_exists table(:continuum_health_reviews"
      assert source =~ "PARTITION OF continuum_events DEFAULT"
      assert source =~ "add_if_not_exists :lineage_id"
      assert source =~ "add_if_not_exists :parent_task_id"
      assert source =~ "references(:continuum_activity_tasks,"
      assert source =~ "on_delete: :nilify_all"
      assert source =~ "create_if_not_exists table(:continuum_activity_attempts"
      assert source =~ "create_if_not_exists table(:continuum_activity_operations"
    end)
  end

  test "generates the complete v0.6.4 to v0.7.0 upgrade" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", [
        "--repo",
        "Continuum.Test.Repo",
        "--from",
        "0.6.4"
      ])

      [path] =
        Path.wildcard("priv/test_repo/migrations/*_upgrade_continuum_v0_6_4_to_v0_7_0.exs")

      source = File.read!(path)

      assert source =~ "add :idempotency_key, :text"
      assert source =~ "continuum_signals_delivery_key_idx"
      assert source =~ "create table(:continuum_run_ingress_keys"
      assert source =~ "add :last_heartbeat_at, :utc_datetime_usec"
      assert source =~ "create table(:continuum_schedules"
      assert source =~ ~s(add :queue, :text, null: false, default: "default")
      assert source =~ "(queue, priority DESC, available_at, scheduled_at)"
      assert source =~ "@disable_ddl_transaction true"
    end)
  end

  test "generates the complete v0.7.1 to v0.7.2 upgrade" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", [
        "--repo",
        "Continuum.Test.Repo",
        "--from",
        "0.7.1"
      ])

      [path] =
        Path.wildcard("priv/test_repo/migrations/*_upgrade_continuum_v0_7_1_to_v0_7_2.exs")

      source = File.read!(path)

      assert source =~ "UPDATE continuum_runs"
      assert source =~ "SET state = 'cancelled'"
      assert source =~ "WHERE state = 'failed' AND error = $1"
      assert source =~ ":erlang.term_to_binary(:cancelled)"
      assert source =~ "def down do"
    end)
  end

  test "rejects unsupported upgrade sources" do
    assert_raise Mix.Error, ~r/unsupported Continuum upgrade source/, fn ->
      in_tmp(fn ->
        Mix.Task.rerun("continuum.gen.migration", [
          "--repo",
          "Continuum.Test.Repo",
          "--from",
          "0.5.1"
        ])
      end)
    end
  end

  defp in_tmp(fun) do
    root = Path.join(System.tmp_dir!(), "continuum-gen-migration-#{System.unique_integer()}")
    File.rm_rf!(root)
    File.mkdir_p!(root)

    try do
      File.cd!(root, fun)
    after
      File.rm_rf(root)
    end
  end
end
