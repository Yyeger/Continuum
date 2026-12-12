defmodule Continuum.Cluster.RetentionRaceTest do
  # Use independent PostgreSQL connections, outside the shared SQL sandbox.
  use Continuum.Test.ClusterCase, async: false

  alias Continuum.{ActivityOperations, Pruner}
  alias Continuum.Runtime.Instance
  alias Continuum.Schema.Snapshot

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
    def run(:continue), do: continue_as_new(:next)
    def run(input), do: Continuum.side_effect(fn -> input end)
  end

  test "a retry cannot miss a snapshot committed after its repeatable read view" do
    {:ok, id} = Continuum.Test.start_postgres(RetryFlow, :input)
    assert {:error, %{state: :failed}} = Continuum.Test.drive(id)
    task = Repo.one!(from(t in ActivityTask, where: t.run_id == ^id))

    retry = fn ->
      ActivityOperations.retry(task.id,
        operator: "test",
        reason: "dependency recovered",
        execute: true
      )
    end

    assert {:ok, {:error, :read_committed_required}} = with_concurrent_snapshot(id, retry)
    assert Repo.get!(Run, id).state == "failed"
    assert Repo.get_by!(Snapshot, run_id: id).through_seq == 1
    assert {:ok, %{status: :executed}} = retry.()
    refute Repo.get_by(Snapshot, run_id: id)
  end

  test "pruning cannot leave a snapshot invisible to the caller's transaction" do
    {:ok, id} = Continuum.Test.start_postgres(Value, :original)
    assert {:ok, %{state: :completed}} = Continuum.Test.drive(id)

    Repo.update_all(from(r in Run, where: r.id == ^id),
      set: [retention_until: ~U[1991-03-01 00:00:00Z]]
    )

    assert {:ok, %{run_ids: [^id]} = plan} = Pruner.plan(repo: Repo)
    prune = fn -> Pruner.execute(plan, repo: Repo) end

    assert {:ok, {:error, :read_committed_required}} = with_concurrent_snapshot(id, prune)
    assert Repo.get!(Run, id).state == "completed"
    assert Repo.get_by!(Snapshot, run_id: id).through_seq == 0
    assert {:ok, %{deleted_run_count: 1}} = prune.()
    refute Repo.get_by(Snapshot, run_id: id)
  end

  test "pruning rechecks a completed child's parent after waiting for a handoff" do
    instance = Instance.default()
    parent = Ecto.UUID.generate()
    child = Ecto.UUID.generate()
    successor = Ecto.UUID.generate()
    :ok = Journal.Postgres.start_run(instance, parent, Value, :parent)

    :ok =
      Journal.Postgres.start_child!(
        instance,
        parent,
        %{
          child_run_id: child,
          input: :done,
          workflow: Value,
          parent_command_id: "child",
          trace_context: nil,
          started_event: %{type: :child_started, seq: 0, child_run_id: child}
        },
        nil
      )

    :ok = Journal.Postgres.complete!(instance, child, :done, nil)
    :ok = Journal.Postgres.fail!(instance, parent, :failed, nil)
    past = DateTime.add(DateTime.utc_now(), -2, :day)
    Repo.update_all(Run, set: [completed_at: past, retention_until: past])
    assert {:ok, %{run_ids: [^child]} = plan} = Pruner.plan(repo: Repo)

    # Model the parent reopening on retry. Hold the actual continuation
    # open until the pruner has read the old link and blocked on the parent.
    Repo.update_all(from(r in Run, where: r.id == ^parent),
      set: [state: "running", completed_at: nil, retention_until: nil]
    )

    {:ok, prune} =
      Repo.transaction(fn ->
        [[pid]] = Repo.query!("SELECT pg_backend_pid()").rows
        event = %{type: :run_continued_as_new, seq: 1, next_run_id: successor}

        ^parent =
          Journal.Postgres.continue_as_new!(instance, parent, successor, child, event, nil)

        prune = Task.async(fn -> Pruner.execute(plan, repo: Repo) end)

        wait_until(fn ->
          Repo.query!(
            "SELECT 1 FROM pg_locks WHERE NOT granted AND $1 = ANY(pg_blocking_pids(pid))",
            [pid]
          ).rows != []
        end)

        prune
      end)

    assert {:error, :plan_changed} = Task.await(prune)
    assert Repo.get!(Run, successor).state == "running"
    assert Repo.get!(Run, child).parent_run_id == successor
  end

  test "archival refuses a pinned transaction without rolling back its caller" do
    {:ok, id} = Continuum.Test.start_postgres(Value, :continue)
    assert {:ok, %{result: :next}} = Continuum.Test.drive(id)
    past = DateTime.add(DateTime.utc_now(), -2, :day)

    Repo.update_all(from(r in Run, where: r.id == ^id),
      set: [completed_at: past, retention_until: past]
    )

    archive = fn ->
      Mix.Task.rerun("continuum.archive_continued_chains", ["--older-than", "1d", "--execute"])
    end

    assert {:ok, ^id} =
             Repo.transaction(fn ->
               Repo.query!("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
               assert_raise Mix.Error, ~r/read_committed_required/, archive
               Repo.get!(Run, id).id
             end)

    archive.()
    refute Repo.get(Run, id)
  end

  defp with_concurrent_snapshot(id, operation) do
    Repo.transaction(fn ->
      Repo.query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
      refute Repo.get_by(Snapshot, run_id: id)

      writer =
        Task.async(fn ->
          instance = Instance.default()
          source = Journal.Postgres.snapshot_source(instance, id)
          events = Journal.Postgres.load(instance, id)
          {:ok, snapshot} = Continuum.Snapshot.compact(id, source.version_hash, events)
          :ok = Journal.Postgres.take_snapshot!(instance, snapshot, source)
          Repo.get_by!(Snapshot, run_id: id)
        end)

      assert %Snapshot{} = Task.await(writer)
      refute Repo.get_by(Snapshot, run_id: id)
      operation.()
    end)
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
