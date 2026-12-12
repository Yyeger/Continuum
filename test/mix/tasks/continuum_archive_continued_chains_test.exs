defmodule Mix.Tasks.Continuum.ArchiveContinuedChainsTest do
  use Continuum.Test.DataCase, async: false

  alias Continuum.Schema.{
    ActivityAttempt,
    ActivityOperation,
    ActivityResult,
    ActivityTask,
    Event,
    Run,
    RunIngressKey,
    Signal,
    Snapshot,
    Timer
  }

  defmodule ArchivedFlow do
    @moduledoc false
    use Continuum.Workflow, retention: :infinity

    def run(input), do: input
  end

  setup do
    previous_shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)

    Repo.delete_all(ActivityResult)
    Repo.delete_all(ActivityOperation)
    Repo.delete_all(ActivityAttempt)
    Repo.delete_all(ActivityTask)
    Repo.delete_all(Timer)
    Repo.delete_all(Signal)
    Repo.delete_all(Snapshot)
    Repo.delete_all(Event)
    Repo.delete_all(Run)

    on_exit(fn -> Mix.shell(previous_shell) end)
  end

  test "archival keeps the root when a legacy start key belongs to a different run" do
    [root, tail] = insert_chain(2)

    Repo.insert!(%RunIngressKey{
      namespace: "default",
      workflow: inspect(ArchivedFlow),
      idempotency_key: "original",
      run_id: root,
      created_at: DateTime.utc_now()
    })

    assert_raise Mix.Error, ~r/idempotency_conflict/, fn ->
      Mix.Task.rerun("continuum.archive_continued_chains", ["--older-than", "30d", "--execute"])
    end

    assert Repo.get(Run, root)
    assert Repo.get(Run, tail)
  end

  test "dry-run reports old non-tail cycles without deleting them" do
    [run1, run2, run3] = insert_chain(3)
    insert_dependent_rows(run1)
    insert_dependent_rows(run2)
    insert_dependent_rows(run3)

    Mix.Task.rerun("continuum.archive_continued_chains", [
      "--repo",
      "Continuum.Test.Repo",
      "--older-than",
      "30d"
    ])

    assert_received {:mix_shell, :info, ["Would delete 2 continued-chain runs"]}
    assert_received {:mix_shell, :info, ["Would delete continuum_events rows: 2"]}
    assert Repo.aggregate(Run, :count) == 3
    assert Repo.aggregate(Event, :count) == 3
  end

  test "execute deletes non-tail cycles and dependent rows while keeping the tail" do
    [run1, run2, run3] = insert_chain(3)
    insert_dependent_rows(run1)
    insert_dependent_rows(run2)
    insert_dependent_rows(run3)

    Mix.Task.rerun("continuum.archive_continued_chains", [
      "--repo",
      "Continuum.Test.Repo",
      "--older-than",
      "30d",
      "--execute"
    ])

    assert_received {:mix_shell, :info, ["Deleted 2 continuum_runs rows"]}

    refute Repo.get(Run, run1)
    refute Repo.get(Run, run2)
    assert Repo.get(Run, run3)

    assert only_run_ids(Event) == [run3]
    assert only_run_ids(Snapshot) == [run3]
    assert only_run_ids(Timer) == [run3]
    assert only_run_ids(Signal) == [run3]
    assert only_run_ids(ActivityAttempt) == [run3]
    assert only_run_ids(ActivityOperation) == [run3]
    assert only_run_ids(ActivityTask) == [run3]
    assert only_run_ids(ActivityResult) == Enum.sort([run1, run2, run3])
  end

  test "the original root handle reaches a live tail after archival" do
    [root, middle, tail] = insert_chain(3, workflow: ArchivedFlow)

    Repo.update_all(
      from(r in Run, where: r.id == ^tail),
      set: [state: "running", result: nil, completed_at: nil, retention_until: nil]
    )

    Mix.Task.rerun("continuum.archive_continued_chains", [
      "--repo",
      "Continuum.Test.Repo",
      "--older-than",
      "30d",
      "--execute"
    ])

    refute Repo.get(Run, root)
    refute Repo.get(Run, middle)
    assert Repo.get(Run, tail)

    instance = Continuum.Runtime.Instance.default()
    assert tail == Continuum.Runtime.Journal.Postgres.resolve_chain_tip(instance, root)

    assert :ok =
             Continuum.signal(root, :go, :payload, journal: Continuum.Runtime.Journal.Postgres)

    assert Repo.one!(from(s in Signal, where: s.run_id == ^tail, select: s.name)) == "go"
    assert :ok = Continuum.cancel(root, journal: Continuum.Runtime.Journal.Postgres)

    assert {:error, %{state: :cancelled}} =
             Continuum.await(root, 500, journal: Continuum.Runtime.Journal.Postgres)
  end

  test "live parent and future retention block deletion" do
    parent_id = insert_run(state: "running")
    [child1, _child2] = insert_chain(2, parent_run_id: parent_id)

    future_root = Ecto.UUID.generate()
    future_tail = Ecto.UUID.generate()

    insert_run(
      id: future_root,
      correlation_id: future_root,
      retention_until: DateTime.utc_now() |> DateTime.add(30, :day)
    )

    insert_run(id: future_tail, correlation_id: future_root, continued_from_run_id: future_root)

    Mix.Task.rerun("continuum.archive_continued_chains", [
      "--repo",
      "Continuum.Test.Repo",
      "--older-than",
      "30d",
      "--execute"
    ])

    assert_received {:mix_shell, :info, ["Deleted 0 continuum_runs rows"]}
    assert Repo.get(Run, child1)
    assert Repo.get(Run, future_root)
  end

  defp insert_chain(count, opts \\ []) do
    run_ids = Enum.map(1..count, fn _ -> Ecto.UUID.generate() end)
    root = hd(run_ids)

    Enum.reduce(run_ids, [], fn run_id, acc ->
      predecessor = List.last(acc)

      insert_run(
        Keyword.merge(opts,
          id: run_id,
          correlation_id: root,
          continued_from_run_id: predecessor
        )
      )

      acc ++ [run_id]
    end)
  end

  defp insert_run(opts) do
    run_id = Keyword.get(opts, :id, Ecto.UUID.generate())
    now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

    workflow = Keyword.get(opts, :workflow, __MODULE__)

    version_hash =
      if function_exported?(workflow, :__continuum_workflow__, 0) do
        workflow.__continuum_workflow__().version_hash
      else
        "archive-test"
      end

    %Run{}
    |> Ecto.Changeset.change(%{
      id: run_id,
      workflow: inspect(workflow),
      version_hash: version_hash,
      state: Keyword.get(opts, :state, "completed"),
      input: :erlang.term_to_binary(%{}),
      result: :erlang.term_to_binary({:continued, "next"}),
      completed_at: Keyword.get(opts, :completed_at, DateTime.add(now, -90, :day)),
      retention_until: Keyword.get(opts, :retention_until, DateTime.add(now, -60, :day)),
      parent_run_id: Keyword.get(opts, :parent_run_id),
      correlation_id: Keyword.get(opts, :correlation_id, run_id),
      continued_from_run_id: Keyword.get(opts, :continued_from_run_id)
    })
    |> Repo.insert!()

    run_id
  end

  defp insert_dependent_rows(run_id) do
    now = DateTime.utc_now() |> DateTime.truncate(:microsecond)
    task_id = Ecto.UUID.generate()

    %Event{}
    |> Ecto.Changeset.change(%{
      run_id: run_id,
      seq: 0,
      event_type: "side_effect",
      payload: :erlang.term_to_binary(%{type: :side_effect}),
      inserted_at: now
    })
    |> Repo.insert!()

    %Snapshot{}
    |> Ecto.Changeset.change(%{
      run_id: run_id,
      through_seq: 0,
      version_hash: "archive-test",
      format_version: 1,
      payload: :erlang.term_to_binary(%{}),
      taken_at: now
    })
    |> Repo.insert!()

    %Timer{}
    |> Ecto.Changeset.change(%{
      id: Ecto.UUID.generate(),
      run_id: run_id,
      fires_at: now,
      fired: true
    })
    |> Repo.insert!()

    %Signal{}
    |> Ecto.Changeset.change(%{
      run_id: run_id,
      name: "archive",
      payload: :erlang.term_to_binary(:ok),
      delivered: true,
      inserted_at: now
    })
    |> Repo.insert!()

    %ActivityTask{}
    |> Ecto.Changeset.change(%{
      id: task_id,
      run_id: run_id,
      lineage_id: task_id,
      seq: 0,
      mfa: :erlang.term_to_binary({__MODULE__, :activity, []}),
      state: "completed",
      scheduled_at: now,
      available_at: now
    })
    |> Repo.insert!()

    %ActivityAttempt{}
    |> Ecto.Changeset.change(%{
      task_id: task_id,
      run_id: run_id,
      lineage_id: task_id,
      attempt: 1,
      outcome: "completed",
      recorded_at: now
    })
    |> Repo.insert!()

    %ActivityOperation{}
    |> Ecto.Changeset.change(%{
      id: Ecto.UUID.generate(),
      task_id: task_id,
      run_id: run_id,
      lineage_id: task_id,
      action: "classify",
      classification: "retryable",
      operator: "archive-test",
      reason: "coverage",
      inserted_at: now
    })
    |> Repo.insert!()

    %ActivityResult{}
    |> Ecto.Changeset.change(%{
      activity_module: inspect(__MODULE__),
      idempotency_key: run_id,
      run_id: run_id,
      seq: 0,
      result: :erlang.term_to_binary(:ok),
      completed_at: now
    })
    |> Repo.insert!()
  end

  defp only_run_ids(schema) do
    Repo.all(from(row in schema, select: row.run_id, order_by: row.run_id))
  end
end
