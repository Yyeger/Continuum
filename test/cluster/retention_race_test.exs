defmodule Continuum.Cluster.RetentionRaceTest do
  # Use independent PostgreSQL connections, outside the shared SQL sandbox.
  use Continuum.Test.ClusterCase, async: false

  defmodule Dependency do
    use Continuum.Activity, retry: [max_attempts: 1]
    def run(_), do: raise("offline")
  end

  defmodule RetryFlow do
    use Continuum.Workflow

    def run(input) do
      :ok = activity(Dependency.run(input))
      :done
    end
  end

  defmodule Value do
    use Continuum.Workflow
    def run(input), do: Continuum.side_effect(fn -> input end)
  end

  test "partition cleanup waits for a concurrent retry and keeps its history" do
    assert {:ok, %{created: ["continuum_events_y1991_m02"]}} =
             Continuum.Partitions.ensure(repo: Repo, start_month: "1991-02", months: 1)

    on_exit(fn -> Repo.query!("DROP TABLE IF EXISTS continuum_events_y1991_m02") end)
    {:ok, id} = Continuum.Test.start_postgres(RetryFlow, :input)
    assert {:error, %{state: :failed}} = Continuum.Test.drive(id)
    task = Repo.one!(from(t in ActivityTask, where: t.run_id == ^id))

    assert %{num_rows: 2} =
             Repo.query!(
               "UPDATE continuum_events SET inserted_at = '1991-02-05' WHERE run_id = $1::text::uuid",
               [id]
             )

    Repo.update_all(from(r in Run, where: r.id == ^id),
      set: [retention_until: ~U[1991-03-01 00:00:00Z]]
    )

    {:ok, cleanup} =
      Repo.transaction(fn ->
        [[pid]] = Repo.query!("SELECT pg_backend_pid()").rows
        opts = [operator: "test", reason: "dependency recovered", execute: true]
        assert {:ok, %{status: :executed}} = Continuum.ActivityOperations.retry(task.id, opts)

        # The second connection still sees the expired run. Hold the retry
        # open until cleanup has selected that partition and requested DDL.
        cleanup =
          Task.async(fn ->
            Mix.Task.rerun("continuum.partitions.drop_old", [
              "--older-than",
              "10000d",
              "--execute"
            ])
          end)

        wait_until(fn ->
          Repo.query!(
            """
            SELECT 1 FROM pg_locks
            WHERE NOT granted AND mode = 'AccessExclusiveLock'
              AND $1 = ANY(pg_blocking_pids(pid))
            """,
            [pid]
          ).rows != []
        end)

        cleanup
      end)

    Task.await(cleanup)
    assert Repo.get!(Run, id).state == "suspended"
    assert Repo.query!("SELECT COUNT(*) FROM ONLY continuum_events_y1991_m02").rows == [[2]]
    assert Repo.aggregate(from(e in Event, where: e.run_id == ^id), :count) == 3
  end

  test "scoped replay uses a caller's stable snapshot across a concurrent history change" do
    {:ok, id} = Continuum.Test.start_postgres(Value, :original, namespace: "one")
    assert {:ok, %{state: :completed}} = Continuum.Test.drive(id)

    assert {:ok, {:error, :insufficient_transaction_isolation}} =
             Repo.transaction(fn -> Continuum.Replay.of_run(id, namespace: "one") end)

    Repo.transaction(fn ->
      Repo.query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
      assert Repo.get!(Run, id).namespace == "one"

      writer =
        Task.async(fn ->
          Repo.transaction(fn ->
            Repo.delete_all(from(e in Event, where: e.run_id == ^id))
            Repo.update_all(from(r in Run, where: r.id == ^id), set: [namespace: "two"])
          end)
        end)

      assert {:ok, {1, _}} = Task.await(writer)

      assert {:ok, %{event_count: 1, agrees_with_stored_result?: true}} =
               Continuum.Replay.of_run(id, namespace: "one")
    end)

    assert {:error, {:run_not_found, ^id}} = Continuum.Replay.of_run(id, namespace: "one")
  end
end
