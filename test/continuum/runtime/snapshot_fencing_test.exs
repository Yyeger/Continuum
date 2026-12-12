defmodule Continuum.Runtime.SnapshotFencingTest do
  use ExUnit.Case,
    async: false,
    parameterize: [
      %{repo: Continuum.Test.Repo},
      %{repo: Continuum.Test.SQLiteRepo, sqlite: true}
    ]

  import Ecto.Query

  alias Continuum.{ActivityOperations, Pruner, Test}
  alias Continuum.Runtime.{Instance, Snapshotter}
  alias Continuum.Schema.{ActivityTask, Run, Snapshot}

  defmodule Dependency do
    use Continuum.Activity, retry: [max_attempts: 1]

    def run(_input) do
      if Agent.get_and_update(__MODULE__, &{&1, false}), do: raise("unavailable")
      :ok
    end
  end

  defmodule Flow do
    use Continuum.Workflow, version: 1

    def run(input) do
      :ok = activity(Dependency.run(input))
      :done
    end
  end

  # Pause outside both transactions, exactly where the snapshotter can be
  # delayed after compacting an immutable prefix and before storing it.
  defmodule PausedJournal do
    def snapshot_source(instance, id),
      do: Instance.journal(instance).snapshot_source(instance, id)

    def load_with_snapshot(instance, id, token),
      do: Instance.journal(instance).load_with_snapshot(instance, id, token)

    def take_snapshot!(instance, snapshot, source) do
      test = Process.get(:test_pid)
      send(test, {:prepared, snapshot})

      receive do
        :resume -> :ok
      after
        5_000 -> raise "snapshot was not resumed"
      end

      result = Instance.journal(instance).take_snapshot!(instance, snapshot, source)
      send(test, {:persisted, result})
      result
    end
  end

  setup %{repo: repo} do
    if repo == Continuum.Test.Repo do
      :ok = Ecto.Adapters.SQL.Sandbox.checkout(repo)
      Ecto.Adapters.SQL.Sandbox.mode(repo, {:shared, self()})
      repo.delete_all(Run)
    else
      Test.SQLiteCase.reset!()
    end

    name = __MODULE__

    children =
      Continuum.children(
        name: name,
        repo: repo,
        heartbeater: false,
        recovery: false,
        dispatcher: false,
        activity_dispatcher: false,
        schedule_runner: false,
        timer_wheel: false,
        signal_router: false,
        version_registry: false
      )

    start_supervised!(%{
      id: name,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
      type: :supervisor
    })

    instance = Instance.lookup(name)
    on_exit(fn -> Instance.register(%{instance | repo: nil}) end)
    %{instance: instance, journal: Instance.journal(instance), opts: [instance: name]}
  end

  test "a snapshot prepared before a manual retry cannot hide the retry",
       %{repo: repo, instance: instance, journal: journal, opts: opts} = ctx do
    start_supervised!(%{
      id: Dependency,
      start: {Agent, :start_link, [fn -> true end, [name: Dependency]]}
    })

    {:ok, id} = Continuum.start(Flow, :value, opts)
    assert {:error, %{state: :failed}} = Test.drive(id, opts)
    {writer, snapshot} = prepare(ctx, id)
    assert snapshot.through_seq == 1

    task = repo.one!(from(t in ActivityTask, where: t.run_id == ^id))
    retry = [operator: "test", reason: "dependency recovered", execute: true] ++ opts
    assert {:ok, %{status: :executed}} = ActivityOperations.retry(task.id, retry)
    resume(writer, {:error, :stale_snapshot})
    :ok = journal.take_snapshot!(instance, snapshot)
    refute repo.exists?(from(s in Snapshot, where: s.run_id == ^id))

    assert {:ok, %{result: :done}} = Test.drive(id, opts)
    {latest, candidate} = prepare(ctx, id)
    assert candidate.through_seq == 3
    resume(latest, :ok)
    assert repo.get_by!(Snapshot, run_id: id).through_seq == 3
  end

  test "pruning and reusing a UUID fences an old writer even under the same timestamp",
       %{repo: repo, instance: instance, journal: journal} = ctx do
    id = Ecto.UUID.generate()
    record(ctx, id, 1)
    started_at = repo.get!(Run, id).started_at
    {writer, snapshot} = prepare(ctx, id)
    prune(repo, id)
    # Replay can distinguish an integer from a float even if they compare equal.
    record(ctx, id, 1.0)
    repo.update_all(from(r in Run, where: r.id == ^id), set: [started_at: started_at])

    resume(writer, {:error, :stale_snapshot})
    :ok = journal.take_snapshot!(instance, snapshot)
    refute repo.exists?(from(s in Snapshot, where: s.run_id == ^id))
  end

  test "a direct restore cannot fill a new run's empty history with an older snapshot",
       %{repo: repo, instance: instance, journal: journal} = ctx do
    id = Ecto.UUID.generate()
    record(ctx, id, :old)
    {writer, snapshot} = prepare(ctx, id)
    prune(repo, id)
    resume(writer, {:error, :stale_snapshot})

    :ok = journal.start_run(instance, id, Flow, :new)
    :ok = journal.complete!(instance, id, :new, nil)

    :ok = journal.take_snapshot!(instance, snapshot)
    refute repo.exists?(from(s in Snapshot, where: s.run_id == ^id))
  end

  test "an ordinary append still permits the older prefix without decoding run input",
       %{repo: repo, instance: instance, journal: journal} = ctx do
    id = Ecto.UUID.generate()
    :ok = journal.start_run(instance, id, Flow, :input)
    :ok = journal.append!(instance, id, event(0, :one), nil)
    repo.update_all(from(r in Run, where: r.id == ^id), set: [input: <<1, 2, 3>>])
    {writer, snapshot} = prepare(ctx, id)
    :ok = journal.append!(instance, id, event(1, :two), nil)
    resume(writer, :ok)
    assert {^snapshot, [%{payload: :two}]} = journal.load_with_snapshot(instance, id, nil)
  end

  defp prepare(%{instance: instance, repo: repo}, id) do
    test = self()
    token = repo.get!(Run, id).lease_token

    writer =
      Task.async(fn ->
        Process.put(:test_pid, test)

        Snapshotter.snapshot_once(instance, id,
          journal: PausedJournal,
          snapshot_threshold: 1,
          lease_token: token
        )
      end)

    assert_receive {:prepared, snapshot}, 2_000
    {writer, snapshot}
  end

  defp resume(writer, expected) do
    send(writer.pid, :resume)
    assert :ok = Task.await(writer)
    assert_receive {:persisted, ^expected}
  end

  defp record(%{instance: instance, journal: journal}, id, value) do
    :ok = journal.start_run(instance, id, Flow, value)
    :ok = journal.append!(instance, id, event(0, value), nil)
    :ok = journal.complete!(instance, id, value, nil)
  end

  defp event(seq, value),
    do: %{
      seq: seq,
      command_id: {:side_effect, seq},
      type: :side_effect,
      kind: :user,
      payload: value
    }

  defp prune(repo, id) do
    past = DateTime.add(DateTime.utc_now(), -1, :day)

    repo.update_all(from(r in Run, where: r.id == ^id),
      set: [retention_until: past, completed_at: past]
    )

    assert {:ok, %{run_ids: [^id]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
  end
end
