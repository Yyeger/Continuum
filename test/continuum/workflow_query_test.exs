defmodule Continuum.WorkflowQueryTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query
  alias Continuum.Runtime.{Instance, Journal}
  alias Continuum.Schema.{ActivityTask, Event, Run, Signal, Snapshot, Timer, WorkflowVersion}

  defmodule Review do
    use Continuum.Workflow, workflow: Demo.Order

    def run(input) do
      set_query(:amount, Continuum.side_effect(fn -> input end))
      set_query(:progress, nil)
      :ok = set_query(:status, :awaiting_review)
      decision = await(signal(:review))
      set_query(:status, {:reviewed, decision})
      Continuum.side_effect(fn -> :complete end)
    end
  end

  defmodule V2 do
    use Continuum.Workflow, workflow: Demo.Order
    def run(_), do: set_query(:status, :new)
  end

  defmodule Approval do
    use Continuum.Workflow

    def run(_) do
      set_query(:status, :waiting)
      decision = await(signal(:decision))
      set_query(:status, decision)
    end
  end

  defmodule Cleanup do
    use Continuum.Workflow

    def run(:next), do: :done

    def run(action) do
      set_query(:status, :pending)

      try do
        case action do
          :wait -> await(signal(:decision))
          :continue -> continue_as_new(:next)
        end
      after
        set_query(:status, :done)
        set_query(:cleanup, true)
      end
    end
  end

  # Stand in for a workflow compiled before the scanner rejected drain/1.
  defmodule LegacyDrain do
    def __continuum_workflow__ do
      %{module: __MODULE__, version: 1, version_hash: :crypto.hash(:sha256, "legacy drain")}
    end

    def run(name) do
      Continuum.Workflow.set_query(:status, :pending)
      Continuum.drain(instance: name)
    end
  end

  defmodule LegacyOperator do
    import Continuum.ActivityOperations, only: [classify: 3]

    def __continuum_workflow__ do
      %{module: __MODULE__, version: 1, version_hash: :crypto.hash(:sha256, "legacy operator")}
    end

    def run({task_id, name}) do
      classify(task_id, :non_retryable,
        instance: name,
        execute: true,
        operator: "ops",
        reason: "manual review"
      )

      Continuum.Workflow.set_query(:status, :classified)
    end
  end

  defmodule FirstEffect do
    use Continuum.Workflow

    def run(_) do
      set_query(:status, :ready)
      activity(ShouldNeverRun.charge(42))
      set_query(:status, :charged)
    end
  end

  defmodule Patch do
    use Continuum.Workflow

    def run(_) do
      set_query(:status, :ready)
      Continuum.patched?(:new)
      set_query(:status, :after_patch)
      String.duplicate("x", 100_000)
    end
  end

  defmodule Payment do
    use Continuum.Activity
    def charge(id), do: {:ok, id}
    def refund(id), do: {:refunded, id}
  end

  defmodule Refunds do
    use Continuum.Workflow

    def run(_) do
      {:ok, _} = activity(Payment.charge(1), compensate: {Payment, :refund, [1]})
      {:ok, _} = activity(Payment.charge(2), compensate: {Payment, :refund, [2]})
      set_query(:status, :refunding)
      compensate_all(mode: :parallel)
      set_query(:status, :refunded)
      :done
    end
  end

  defmodule Forever do
    use Continuum.Workflow
    def run(_), do: loop(0)
    defp loop(n), do: loop(n + 1)
  end

  setup %{repo: repo} do
    if repo == Continuum.Test.Repo do
      owner = Ecto.Adapters.SQL.Sandbox.start_owner!(repo, shared: true)
      on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(owner) end)
    else
      Continuum.Test.SQLiteCase.reset!()
    end

    name = __MODULE__

    children =
      Continuum.children(
        name: name,
        repo: repo,
        dispatcher: false,
        activity_dispatcher: false,
        timer_wheel: false,
        schedule_runner: false,
        signal_router: false,
        version_registry: false,
        recovery: false
      )

    start_supervised!(%{
      id: name,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
      type: :supervisor
    })

    on_exit(fn -> :persistent_term.erase({Instance, name}) end)
    instance = Instance.lookup(name)

    %{
      opts: [instance: name, namespace: "retail"],
      instance: instance,
      journal: Instance.journal(instance)
    }
  end

  test "answers the pinned version at a wait and after completion with or without a snapshot",
       %{opts: opts, instance: instance, journal: journal, repo: repo} do
    {:ok, id} = Continuum.start(Review, 12, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)
    {:ok, _} = Continuum.VersionRegistry.ensure_registered(V2)
    assert {:ok, :awaiting_review} = Continuum.query(id, :status, opts)
    assert {:ok, nil} = Continuum.query(id, :progress, opts)
    assert {:error, :query_not_found} = Continuum.query(id, :unknown, opts)

    assert {:error, :not_found} =
             Continuum.query(id, :amount, Keyword.put(opts, :namespace, "other"))

    :ok = Continuum.signal(id, :review, :approved, opts)
    assert {:ok, %{result: :complete}} = Continuum.Test.drive(id, opts)

    hash = Review.__continuum_workflow__().version_hash
    {:ok, snapshot} = Continuum.Snapshot.compact(id, hash, journal.load(instance, id))
    :ok = journal.take_snapshot!(instance, snapshot)
    assert {:error, :query_not_found} = Continuum.query(id, false, opts)
    before = state(repo)

    for enabled <- [true, false] do
      options = [snapshot: enabled] ++ opts
      assert {:ok, {:reviewed, :approved}} = Continuum.query(id, :status, options)
      assert {:ok, 12} = Continuum.query(id, :amount, options)
    end

    assert state(repo) == before

    assert {:error, :history_event_limit} =
             Continuum.query(id, :status, [snapshot: false, max_events: 1] ++ opts)

    assert {:error, :snapshot_too_large} =
             Continuum.query(id, :status, [max_history_bytes: 1] ++ opts)

    repo.update_all(from(s in Snapshot, where: s.run_id == ^id),
      set: [payload: :erlang.term_to_binary(:invalid)]
    )

    assert {:ok, {:reviewed, :approved}} = Continuum.query(id, :status, opts)
  end

  test "a completed approval cannot revert to waiting when its event partition expires",
       %{opts: opts, instance: instance, journal: journal, repo: repo} do
    {:ok, id} = Continuum.start(Approval, nil, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)
    assert {:ok, :waiting} = Continuum.query(id, :status, opts)
    :ok = Continuum.signal(id, :decision, :approved, opts)
    assert {:ok, %{state: :completed}} = Continuum.Test.drive(id, opts)
    assert {:ok, :approved} = Continuum.query(id, :status, opts)

    hash = Approval.__continuum_workflow__().version_hash
    {:ok, snapshot} = Continuum.Snapshot.compact(id, hash, journal.load(instance, id))
    repo.delete_all(from(e in Event, where: e.run_id == ^id))
    assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)

    :ok = journal.take_snapshot!(instance, snapshot)
    assert {:ok, :approved} = Continuum.query(id, :status, opts)
    assert {:error, :incomplete_history} = Continuum.query(id, :status, [snapshot: false] ++ opts)

    for steps <- [%{}, %{0 => Map.delete(snapshot.steps_by_seq[0], :result)}] do
      repo.update_all(from(s in Snapshot, where: s.run_id == ^id),
        set: [payload: Continuum.Snapshot.encode(%{snapshot | steps_by_seq: steps})]
      )

      assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)
    end
  end

  test "cleanup updates the answer only after the wait actually returns", %{opts: opts} do
    {:ok, id} = Continuum.start(Cleanup, :wait, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)
    assert {:ok, :pending} = Continuum.query(id, :status, opts)
    assert {:error, :query_not_found} = Continuum.query(id, :cleanup, opts)

    :ok = Continuum.signal(id, :decision, :approved, opts)
    assert {:ok, %{result: :approved}} = Continuum.Test.drive(id, opts)
    assert {:ok, :done} = Continuum.query(id, :status, opts)
    assert {:ok, true} = Continuum.query(id, :cleanup, opts)
  end

  test "a continuation freezes its predecessor's answer before cleanup", %{opts: opts} do
    {:ok, id} = Continuum.start(Cleanup, :continue, opts)
    assert {:ok, %{result: :done}} = Continuum.Test.drive(id, opts)
    assert {:ok, :pending} = Continuum.query(id, :status, opts)
    assert {:error, :query_not_found} = Continuum.query(id, :cleanup, opts)
  end

  test "replaying a previously compiled workflow cannot drain the runtime",
       %{opts: opts, instance: instance, journal: journal} do
    id = Ecto.UUID.generate()
    :ok = journal.start_run(instance, id, LegacyDrain, instance.name, namespace: "retail")
    assert Continuum.ready?(opts)
    assert {:error, :replay_failed} = Continuum.query(id, :status, opts)

    assert {:error, {:error, %Continuum.ReadOnlyJournalError{operation: :drain}, _}} =
             Continuum.Replay.run(LegacyDrain, instance.name, [])

    assert Continuum.ready?(opts)
  end

  test "a named query cannot classify an activity through a previously compiled workflow",
       %{repo: repo, opts: opts, instance: instance, journal: journal} do
    {:ok, run_id} = Continuum.start(Refunds, nil, opts)
    assert {:ok, %{state: :completed}} = Continuum.Test.drive(run_id, opts)
    [task | _] = repo.all(from(t in ActivityTask, where: t.run_id == ^run_id))
    id = Ecto.UUID.generate()
    input = {task.id, instance.name}
    :ok = journal.start_run(instance, id, LegacyOperator, input, namespace: "retail")

    assert {:error, :replay_failed} = Continuum.query(id, :status, opts)

    assert {:error, {:error, %Continuum.ReadOnlyJournalError{operation: :classify}, _}} =
             Continuum.Replay.run(LegacyOperator, input, [])

    refute repo.exists?(Continuum.Schema.ActivityOperation)
  end

  test "a cancelled run can show a recorded wait until that history is removed",
       %{repo: repo, opts: opts} do
    {:ok, id} = Continuum.start(Approval, nil, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)
    :ok = Continuum.cancel(id, opts)
    assert {:ok, :waiting} = Continuum.query(id, :status, opts)
    repo.delete_all(from(e in Event, where: e.run_id == ^id))
    assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)
    repo.update_all(from(r in Run, where: r.id == ^id), set: [state: "failed"])
    assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)
  end

  test "missing events require a snapshot covering the exact gap",
       %{opts: opts, instance: instance, journal: journal, repo: repo} do
    {:ok, id} = Continuum.start(Review, 12, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)
    :ok = Continuum.signal(id, :review, :approved, opts)
    assert {:ok, %{state: :completed}} = Continuum.Test.drive(id, opts)
    hash = Review.__continuum_workflow__().version_hash
    [first | _] = journal.load(instance, id)
    {:ok, snapshot} = Continuum.Snapshot.compact(id, hash, [first])

    repo.delete_all(from(e in Event, where: e.run_id == ^id and e.seq == 0))
    assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)
    :ok = journal.take_snapshot!(instance, snapshot)
    assert {:ok, {:reviewed, :approved}} = Continuum.query(id, :status, opts)

    repo.delete_all(from(e in Event, where: e.run_id == ^id and e.seq == 2))
    assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)
  end

  test "the tail cannot schedule an activity, start workers, or register a missing version",
       %{opts: opts, instance: instance, journal: journal, repo: repo} do
    id = Ecto.UUID.generate()
    :ok = journal.start_run(instance, id, FirstEffect, 1, namespace: "retail")
    repo.delete_all(WorkflowVersion)
    before = state(repo)
    assert {:ok, :ready} = Continuum.query(id, :status, opts)
    assert [] == Registry.lookup(instance.registry, id)
    assert state(repo) == before
    assert {:error, :invalid_query_options} = Continuum.query(id, :status, [against: V2] ++ opts)
    assert {:error, :invalid_journal} = Continuum.query(id, :status, [journal: Fake] ++ opts)

    assert {:error, :invalid_query_options} =
             Continuum.query(id, :status, [timeout_ms: 5001] ++ opts)

    repo.update_all(from(r in Run, where: r.id == ^id), set: [version_hash: "missing"])
    assert {:error, :unknown_version} = Continuum.query(id, :status, opts)
  end

  test "an unrecorded patch suspends and a large terminal result is not fetched",
       %{opts: opts, instance: instance, journal: journal, repo: repo} do
    id = Ecto.UUID.generate()
    :ok = journal.start_run(instance, id, Patch, 1, namespace: "retail")
    assert {:ok, :ready} = Continuum.query(id, :status, opts)
    assert [] == journal.load(instance, id)
    {:ok, done} = Continuum.start(Patch, 1, opts)
    assert {:ok, %{state: :completed}} = Continuum.await(done, 2_000, opts)
    assert {:ok, :after_patch} = Continuum.query(done, :status, opts)
    assert {:error, :run_payload_too_large} = Continuum.Observer.replay_report(done, opts)
    assert repo.get!(Run, done).state == "completed"
  end

  test "queries do not consume pending signals or extend history", %{repo: repo, opts: opts} do
    {:ok, id} = Continuum.start(Review, 12, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)

    repo.insert!(%Signal{
      run_id: id,
      correlation_id: id,
      name: "review",
      payload: :erlang.term_to_binary(:approved),
      inserted_at: DateTime.utc_now()
    })

    before = state(repo)
    assert {:ok, :awaiting_review} = Continuum.query(id, :status, opts)

    if repo == Continuum.Test.Repo,
      do: assert({:ok, :awaiting_review} = Continuum.query(id, :status))

    assert state(repo) == before
  end

  test "parallel compensations replay without dispatch or drift, including a snapshot prefix",
       %{opts: opts, instance: instance, journal: journal, repo: repo} do
    {:ok, id} = Continuum.start(Refunds, nil, opts)
    assert {:ok, %{state: :completed, result: :done}} = Continuum.Test.drive(id, opts)
    history = journal.load(instance, id)

    assert Enum.map(Enum.drop(history, 4), & &1.type) == [
             :compensation_scheduled,
             :compensation_scheduled,
             :compensation_completed,
             :compensation_completed
           ]

    hash = Refunds.__continuum_workflow__().version_hash
    {:ok, snapshot} = Continuum.Snapshot.compact(id, hash, history)
    assert snapshot.through_seq == 3
    :ok = journal.take_snapshot!(instance, snapshot)
    before = state(repo)
    assert {:ok, :refunded} = Continuum.query(id, :status, opts)
    assert {:ok, :refunded} = Continuum.query(id, :status, [snapshot: false] ++ opts)
    assert state(repo) == before

    repo.delete_all(from(e in Event, where: e.run_id == ^id and e.seq >= 6))
    assert {:error, :incomplete_history} = Continuum.query(id, :status, opts)

    repo.update_all(from(r in Run, where: r.id == ^id),
      set: [state: "suspended", completed_at: nil]
    )

    before = state(repo)
    assert {:ok, :refunding} = Continuum.query(id, :status, opts)
    assert state(repo) == before
  end

  test "an uppercase UUID resolves to the same run in queries and Observer", %{
    opts: opts,
    repo: repo
  } do
    id = String.upcase(Ecto.UUID.generate())
    assert {:ok, started_id} = Continuum.start(Approval, nil, [run_id: id] ++ opts)
    assert started_id == if(repo == Continuum.Test.Repo, do: String.downcase(id), else: id)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)
    assert {:ok, :waiting} = Continuum.query(id, :status, opts)
    scope = %{instance: opts[:instance], allowed: ["retail"]}
    assert "retail" = Continuum.Observer.Scope.run_namespace(scope, id)
    assert {:ok, %{namespace: "retail"}} = Continuum.Observer.get_run(id, opts)

    assert {:ok, %{entries: [%{type: :signal_awaited}]}} =
             Continuum.Observer.list_events(id, opts)

    assert :ok = Continuum.signal(id, :decision, :approved, opts)
    assert {:ok, %{state: :completed}} = Continuum.Test.drive(id, opts)
    assert {:ok, :approved} = Continuum.query(id, :status, opts)
    assert {:ok, %{outcome: :completed}} = Continuum.Observer.replay_report(id, opts)
  end

  test "direct scoped replay checks the isolation of an existing transaction", %{
    repo: repo,
    opts: opts
  } do
    {:ok, id} = Continuum.start(Approval, nil, opts)
    :ok = Continuum.Test.drive_until_state(id, [:suspended], opts)

    assert {:ok, result} = repo.transaction(fn -> Continuum.Replay.of_run(id, opts) end)

    if repo == Continuum.Test.Repo do
      assert {:error, :insufficient_transaction_isolation} = result
    else
      assert {:ok, %{outcome: :suspended}} = result
    end

    assert :ok = Continuum.cancel(id, opts)
  end

  test "timeouts are bounded", %{opts: opts, instance: instance, journal: journal} do
    id = Ecto.UUID.generate()
    :ok = journal.start_run(instance, id, Forever, :input, namespace: "retail")
    assert {:error, :replay_timeout} = Continuum.query(id, :status, [timeout_ms: 60] ++ opts)
  end

  test "in-memory replay answers without executing the first activity", %{instance: instance} do
    id = Ecto.UUID.generate()
    :ok = Journal.InMemory.start_run(instance, id, FirstEffect, :value)

    assert {:ok, :ready} =
             Continuum.query(id, :status, instance: instance, journal: Journal.InMemory)

    assert [] == Journal.InMemory.load(instance, id)
  end

  defp state(repo) do
    for table <- [Run, ActivityTask, Timer, Event, Signal, Snapshot, WorkflowVersion],
        do: {table, Enum.sort(repo.all(table))}
  end
end
