defmodule Mix.Tasks.Continuum.PartitionsTest do
  use Continuum.Test.DataCase, async: false

  alias Continuum.Runtime.Journal.Postgres

  defmodule SomeWorkflow do
    @moduledoc false

    def __continuum_workflow__ do
      %{
        module: __MODULE__,
        entrypoint: __MODULE__,
        version: 1,
        version_hash: :crypto.hash(:sha256, "partitions-test")
      }
    end
  end

  setup do
    previous_shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)

    on_exit(fn ->
      Mix.shell(previous_shell)
    end)
  end

  test "create dry-runs and executes a multi-month horizon idempotently" do
    partitions = ~w(
      continuum_events_y2031_m01
      continuum_events_y2031_m02
      continuum_events_y2031_m03
    )

    Enum.each(partitions, &drop_partition/1)

    Mix.Task.rerun("continuum.partitions.create", ["2031-01", "--months", "3"])

    Enum.each(partitions, fn partition ->
      refute partition_exists?(partition)
      assert_received {:mix_shell, :info, ["Would create " <> ^partition]}
    end)

    args = ["2031-01", "--months", "3", "--execute"]
    Mix.Task.rerun("continuum.partitions.create", args)
    Mix.Task.rerun("continuum.partitions.create", args)

    Enum.each(partitions, fn partition -> assert partition_exists?(partition) end)
    Enum.each(partitions, &drop_partition/1)
  end

  test "list reports managed partitions and row counts" do
    Mix.Task.rerun("continuum.partitions.create", ["2030-02", "--execute"])

    Mix.Task.rerun("continuum.partitions.list", [])

    assert_received {:mix_shell, :info, ["continuum_events_y2030_m02\t0"]}
  end

  test "parent inserts route events into the generated month partitions" do
    Mix.Task.rerun("continuum.partitions.create", ["2030-03", "--execute"])
    Mix.Task.rerun("continuum.partitions.create", ["2030-04", "--execute"])

    march_run = Ecto.UUID.generate()
    april_run = Ecto.UUID.generate()
    payload = :erlang.term_to_binary(%{type: :side_effect, kind: :user, payload: :ok})

    insert_event(march_run, 0, payload, ~U[2030-03-15 00:00:00Z])
    insert_event(april_run, 0, payload, ~U[2030-04-15 00:00:00Z])

    assert event_partition(march_run) == "continuum_events_y2030_m03"
    assert event_partition(april_run) == "continuum_events_y2030_m04"
  end

  test "drop_old is dry-run by default and drops only expired partitions when executed" do
    partition = "continuum_events_y2000_m01"
    Mix.Task.rerun("continuum.partitions.create", ["2000-01", "--execute"])

    run_id = Ecto.UUID.generate()
    :ok = Postgres.start_run(Continuum.Runtime.Instance.default(), run_id, SomeWorkflow, %{})

    Repo.update_all(
      from(r in Continuum.Schema.Run, where: r.id == ^run_id),
      set: [state: "completed", retention_until: ~U[2000-02-01 00:00:00Z]]
    )

    payload = :erlang.term_to_binary(%{type: :side_effect, kind: :user, payload: :expired})
    insert_event(run_id, 0, payload, ~U[2000-01-15 00:00:00Z])
    create_activity_results_fixture(run_id)
    flush_mix_shell()

    handler_id = "partition-drop-test-#{System.unique_integer()}"

    :ok =
      :telemetry.attach(
        handler_id,
        [:continuum, :partition, :dropped],
        fn event, measurements, metadata, test_pid ->
          send(test_pid, {:telemetry, event, measurements, metadata})
        end,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)

    Mix.Task.rerun("continuum.partitions.drop_old", ["--older-than", "180d"])
    assert partition_exists?(partition)
    assert_received {:mix_shell, :info, ["Would drop " <> ^partition]}
    assert activity_results_count() == 1

    assert_received {:telemetry, [:continuum, :partition, :dropped], %{count: dry_run_count},
                     %{dry_run?: true, partitions: dry_run_partitions}}

    assert partition in dry_run_partitions
    assert dry_run_count == length(dry_run_partitions)

    Mix.Task.rerun("continuum.partitions.drop_old", ["--older-than", "180d", "--execute"])
    refute partition_exists?(partition)
    assert_received {:mix_shell, :info, ["Dropped " <> ^partition]}
    assert activity_results_count() == 1

    assert_received {:telemetry, [:continuum, :partition, :dropped], %{count: execute_count},
                     %{dry_run?: false, partitions: execute_partitions}}

    assert partition in execute_partitions
    assert execute_count == length(execute_partitions)
  end

  test "drop_old skips a custom subpartitioned month and active runs with stale deadlines" do
    Repo.query!("""
    CREATE TABLE continuum_events_y1991_m01 PARTITION OF continuum_events
    FOR VALUES FROM ('1991-01-01') TO ('1991-02-01') PARTITION BY RANGE (inserted_at)
    """)

    Mix.Task.rerun("continuum.partitions.create", ["1991-02", "--execute"])
    run_id = Ecto.UUID.generate()
    :ok = Postgres.start_run(Continuum.Runtime.Instance.default(), run_id, SomeWorkflow, %{})

    Repo.update_all(from(r in Continuum.Schema.Run, where: r.id == ^run_id),
      set: [retention_until: ~U[1991-03-01 00:00:00Z]]
    )

    insert_event(run_id, 0, :erlang.term_to_binary(:active), ~U[1991-02-03 00:00:00Z])
    Mix.Task.rerun("continuum.partitions.drop_old", ["--older-than", "180d", "--execute"])
    assert partition_exists?("continuum_events_y1991_m01")
    assert partition_exists?("continuum_events_y1991_m02")
  end

  test "drop_old honors the older-than cutoff" do
    partition = "continuum_events_y2020_m01"
    drop_partition(partition)

    Mix.Task.rerun("continuum.partitions.create", ["2020-01", "--execute"])
    flush_mix_shell()

    Mix.Task.rerun("continuum.partitions.drop_old", [
      "--older-than",
      "3000d",
      "--execute"
    ])

    assert partition_exists?(partition)
    refute_received {:mix_shell, :info, ["Dropped " <> ^partition]}
    drop_partition(partition)
  end

  test "partition tasks reject unknown and malformed arguments" do
    assert_raise Mix.Error, ~r/invalid options/, fn ->
      Mix.Task.rerun("continuum.partitions.create", ["--montsh", "3"])
    end

    assert_raise Mix.Error, ~r/--months must be an integer between/, fn ->
      Mix.Task.rerun("continuum.partitions.create", ["--months", "0"])
    end

    assert_raise Mix.Error, ~r/--older-than must be a non-negative duration/, fn ->
      Mix.Task.rerun("continuum.partitions.drop_old", ["--older-than", "six months"])
    end

    assert_raise Mix.Error, ~r/invalid options/, fn ->
      Mix.Task.rerun("continuum.partitions.drop_old", ["--force"])
    end

    assert_raise Mix.Error, ~r/unexpected partition list arguments/, fn ->
      Mix.Task.rerun("continuum.partitions.list", ["--unknown"])
    end
  end

  defp insert_event(run_id, seq, payload, inserted_at) do
    Repo.query!(
      """
      INSERT INTO continuum_events (run_id, seq, event_type, payload, inserted_at)
      VALUES ($1, $2, 'side_effect', $3, $4::timestamptz)
      """,
      [dump_uuid(run_id), seq, payload, inserted_at]
    )
  end

  defp event_partition(run_id) do
    %{rows: [[partition]]} =
      Repo.query!(
        """
        SELECT tableoid::regclass::text
        FROM continuum_events
        WHERE run_id = $1
        """,
        [dump_uuid(run_id)]
      )

    partition
  end

  defp partition_exists?(partition) do
    %{rows: [[name]]} = Repo.query!("SELECT to_regclass($1)::text", [partition])
    name == partition
  end

  defp drop_partition(partition) do
    Repo.query!("DROP TABLE IF EXISTS \"#{partition}\"")
  end

  defp create_activity_results_fixture(run_id) do
    unless table_exists?("continuum_activity_results") do
      Repo.query!("""
      CREATE TABLE continuum_activity_results (
        activity_module text NOT NULL,
        idempotency_key text NOT NULL,
        run_id uuid NOT NULL,
        seq bigint NOT NULL,
        result bytea NOT NULL,
        completed_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (activity_module, idempotency_key)
      )
      """)
    end

    Repo.query!(
      """
      INSERT INTO continuum_activity_results
        (activity_module, idempotency_key, run_id, seq, result)
      VALUES ('SomeActivity', 'key-1', $1, 0, $2)
      """,
      [dump_uuid(run_id), :erlang.term_to_binary(:ok)]
    )
  end

  defp table_exists?(table) do
    %{rows: [[exists?]]} = Repo.query!("SELECT to_regclass($1) IS NOT NULL", [table])
    exists?
  end

  defp activity_results_count do
    %{rows: [[count]]} = Repo.query!("SELECT count(*) FROM continuum_activity_results")
    count
  end

  defp dump_uuid(run_id) do
    {:ok, dumped} = Ecto.UUID.dump(run_id)
    dumped
  end

  defp flush_mix_shell do
    receive do
      {:mix_shell, _, _} -> flush_mix_shell()
    after
      0 -> :ok
    end
  end
end
