defmodule Continuum.SQLite.SchemaTest do
  use ExUnit.Case, async: false

  @moduletag :sqlite

  alias Continuum.Test.{SQLiteCase, SQLiteRepo}

  @tables ~w(
    continuum_activity_attempts
    continuum_activity_operations
    continuum_activity_results
    continuum_activity_tasks
    continuum_events
    continuum_health_reviews
    continuum_recurring_schedules
    continuum_run_ingress_keys
    continuum_runs
    continuum_schedules
    continuum_sequences
    continuum_signals
    continuum_snapshots
    continuum_timers
    continuum_workflow_versions
  )

  test "the generator emits the SQLite schema for SQLite repos" do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", ["--repo", "Continuum.Test.SQLiteRepo"])

      [path] = Path.wildcard("priv/sq_lite_repo/migrations/*_create_continuum_tables.exs")
      source = File.read!(path)

      assert {:ok, _ast} = Code.string_to_quoted(source)
      assert source =~ "CREATE TABLE continuum_sequences"
      assert source =~ "VALUES ('lease_token', 0)"
      assert source =~ "start_id BLOB NOT NULL DEFAULT (randomblob(16))"
      assert source =~ ~r/CREATE TABLE continuum_activity_results .*?\btask_id TEXT,/s
      assert source =~ "PRIMARY KEY (run_id, seq)"
      assert source =~ "WITHOUT ROWID"
      assert source =~ "continuum_runs_ingress_key_idx"
      assert source =~ "continuum_signals_delivery_key_idx"
      assert source =~ "CONSTRAINT continuum_recurring_contract CHECK"
      assert source =~ "cron_expression TEXT"
      assert source =~ "time_zone TEXT NOT NULL DEFAULT 'Etc/UTC'"
      refute source =~ "PARTITION"
      refute source =~ "SEQUENCE"
      refute source =~ "USING gin"
    end)
  end

  test "SQLite installations cannot request PostgreSQL upgrade migrations" do
    assert_raise Mix.Error, ~r/PostgreSQL-only/, fn ->
      in_tmp(fn ->
        Mix.Task.rerun("continuum.gen.migration", [
          "--repo",
          "Continuum.Test.SQLiteRepo",
          "--from",
          "0.8.1"
        ])
      end)
    end
  end

  defp with_upgrade(version, filename, fun) do
    in_tmp(fn ->
      Mix.Task.rerun("continuum.gen.migration", [
        "--repo",
        "Continuum.Test.SQLiteRepo",
        "--from",
        version
      ])

      [path] = Path.wildcard("priv/sq_lite_repo/migrations/*_#{filename}.exs")
      [{migration, _}] = Code.compile_file(path)
      {:ok, pid} = SQLiteRepo.start_link(name: nil, database: "upgrade.db", pool_size: 1)

      try do
        SQLiteRepo.put_dynamic_repo(pid)
        fun.(migration, all: true, dynamic_repo: pid, log: false)
      after
        SQLiteRepo.put_dynamic_repo(SQLiteRepo)
        GenServer.stop(pid)
        :code.purge(migration)
        :code.delete(migration)
      end
    end)
  end

  test "upgrading an existing SQLite interval leaves its cursor unchanged" do
    with_upgrade("0.10.0", "add_continuum_cron_schedules", fn migration, opts ->
      SQLiteRepo.query!(
        "CREATE TABLE continuum_recurring_schedules (every_ms INTEGER, next_occurrence_at TEXT)"
      )

      SQLiteRepo.query!(
        "INSERT INTO continuum_recurring_schedules VALUES (1500, '2026-01-01T00:00:00.123456Z')"
      )

      assert [1] = Ecto.Migrator.run(SQLiteRepo, [{1, migration}], :up, opts)

      assert [[1500, "2026-01-01T00:00:00.123456Z", nil, "Etc/UTC", nil]] =
               SQLiteRepo.query!("SELECT * FROM continuum_recurring_schedules").rows

      assert [1] = Ecto.Migrator.run(SQLiteRepo, [{1, migration}], :down, opts)

      assert [[1500, "2026-01-01T00:00:00.123456Z"]] =
               SQLiteRepo.query!("SELECT * FROM continuum_recurring_schedules").rows
    end)
  end

  test "the 0.11.0 upgrade assigns distinct start IDs and leaves legacy result ownership unknown" do
    with_upgrade("0.11.0", "add_continuum_run_and_result_identities", fn migration, opts ->
      SQLiteRepo.query!("""
      CREATE TABLE continuum_runs (
        id TEXT PRIMARY KEY, namespace TEXT, state TEXT, correlation_id TEXT,
        continued_from_run_id TEXT, parent_run_id TEXT
      )
      """)

      SQLiteRepo.query!("""
      INSERT INTO continuum_runs VALUES
        ('a', 'retail', 'completed', 'a', NULL, NULL),
        ('b', 'retail', 'completed', 'a', 'a', NULL),
        ('c', 'retail', 'suspended', 'a', 'b', NULL),
        ('child', 'retail', 'completed', 'child', NULL, 'a'),
        ('other', 'billing', 'completed', 'other', NULL, 'a')
      """)

      SQLiteRepo.query!("CREATE TABLE continuum_activity_results (run_id TEXT, result BLOB)")

      SQLiteRepo.query!(
        "INSERT INTO continuum_activity_results VALUES ('a', X'01'), ('b', X'02')"
      )

      assert [1] = Ecto.Migrator.run(SQLiteRepo, [{1, migration}], :up, opts)

      assert [["a", <<_::128>> = first], ["b", <<_::128>> = second]] =
               SQLiteRepo.query!("SELECT id, start_id FROM continuum_runs ORDER BY id LIMIT 2").rows

      refute first == second

      assert [["child", "c"], ["other", "a"]] =
               SQLiteRepo.query!("""
               SELECT id, parent_run_id FROM continuum_runs
               WHERE parent_run_id IS NOT NULL ORDER BY id
               """).rows

      assert [["a", <<1>>, nil], ["b", <<2>>, nil]] =
               SQLiteRepo.query!(
                 "SELECT run_id, result, task_id FROM continuum_activity_results ORDER BY run_id"
               ).rows

      assert [1] = Ecto.Migrator.run(SQLiteRepo, [{1, migration}], :down, opts)
      refute "start_id" in SQLiteRepo.query!("SELECT * FROM continuum_runs LIMIT 0").columns

      assert [["a", <<1>>], ["b", <<2>>]] =
               SQLiteRepo.query!("SELECT * FROM continuum_activity_results ORDER BY run_id").rows
    end)
  end

  test "the generated migration migrates up and down on a fresh database" do
    database = Path.join(System.tmp_dir!(), "continuum-schema-#{System.unique_integer()}.db")
    {:ok, pid} = SQLiteRepo.start_link(name: nil, database: database, pool_size: 1)

    try do
      SQLiteRepo.put_dynamic_repo(pid)

      assert [1] = SQLiteCase.migrate!(SQLiteRepo, dynamic_repo: pid, log: false)
      assert tables() == @tables

      assert %{rows: [["lease_token", 0]]} =
               SQLiteRepo.query!("SELECT name, value FROM continuum_sequences")

      assert [1] =
               Ecto.Migrator.run(
                 SQLiteRepo,
                 [{1, SQLiteCase.migration_module()}],
                 :down,
                 all: true,
                 dynamic_repo: pid,
                 log: false
               )

      assert tables() == []
    after
      SQLiteRepo.put_dynamic_repo(SQLiteRepo)
      GenServer.stop(pid)
      Enum.each(["", "-wal", "-shm"], &File.rm(database <> &1))
    end
  end

  defp tables do
    %{rows: rows} =
      SQLiteRepo.query!("""
      SELECT name FROM sqlite_master
      WHERE type = 'table' AND name LIKE 'continuum_%'
      ORDER BY name
      """)

    List.flatten(rows)
  end

  defp in_tmp(fun) do
    root = Path.join(System.tmp_dir!(), "continuum-sqlite-migration-#{System.unique_integer()}")
    File.rm_rf!(root)
    File.mkdir_p!(root)

    try do
      File.cd!(root, fun)
    after
      File.rm_rf(root)
    end
  end
end
