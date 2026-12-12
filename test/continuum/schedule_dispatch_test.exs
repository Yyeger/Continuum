defmodule Continuum.ScheduleDispatchTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query

  alias Continuum.Runtime.{Instance, ScheduleRunner}
  alias Continuum.Schedules
  alias Continuum.Schema.{Run, Schedule}
  alias Continuum.Test.{Repo, SQLiteCase, SQLiteRepo}

  defmodule Flow do
    use Continuum.Workflow
    def run(input), do: input
  end

  setup %{repo: repo} do
    case repo do
      Repo ->
        owner = Ecto.Adapters.SQL.Sandbox.start_owner!(repo, shared: true)
        on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(owner) end)

      SQLiteRepo ->
        SQLiteCase.reset!()
    end

    children =
      Continuum.children(
        name: __MODULE__,
        repo: repo,
        recovery: false,
        dispatcher: false,
        activity_dispatcher: false,
        timer_wheel: false,
        schedule_runner: false,
        signal_router: false,
        version_registry: false
      )

    start_supervised!(%{
      id: __MODULE__,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
      type: :supervisor
    })

    instance = Instance.lookup(__MODULE__)
    on_exit(fn -> Instance.register(%{instance | repo: nil}) end)
    %{opts: [instance: instance], due: DateTime.add(DateTime.utc_now(), -1, :second)}
  end

  test "a crash after run insertion converges only on the matching occurrence", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    for same_occurrence? <- [true, false] do
      id = Ecto.UUID.generate()
      run_id = Ecto.UUID.generate()
      key = if same_occurrence?, do: "schedule:#{id}"

      assert {:ok, ^id} =
               Continuum.schedule_at(Flow, 7, due, [id: id, run_id: run_id] ++ opts)

      instance = opts[:instance]
      journal = Instance.journal(instance)
      :ok = journal.start_run(instance, run_id, Flow, 7, idempotency_key: key)

      assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
      assert {:ok, %{run_id: ^run_id} = row} = Schedules.get(id, opts)

      if same_occurrence? do
        assert row.state == :started
      else
        assert row.state == :failed
        assert row.last_error =~ "run_id_collision"
      end
    end

    assert repo.aggregate(Run, :count) == 2
  end

  test "an occurrence key reserved for a different run cannot satisfy a start", %{
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    instance = opts[:instance]
    journal = Instance.journal(instance)

    :ok =
      journal.start_run(instance, Ecto.UUID.generate(), Flow, :unrelated,
        idempotency_key: "schedule:#{id}"
      )

    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert {:ok, %{state: :failed, last_error: error}} = Schedules.get(id, opts)
    assert error =~ "idempotency_key_collision"
  end

  test "an unreadable claim backs off and eventually fails without blocking the batch", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, bad} = Continuum.schedule_at(Flow, :bad, DateTime.add(due, -1), opts)
    {:ok, good} = Continuum.schedule_at(Flow, :good, due, opts)
    query = from(s in Schedule, where: s.id == ^bad)
    repo.update_all(query, set: [input: <<"broken">>])

    assert {:ok, 2} = ScheduleRunner.dispatch_once(opts)
    assert {:ok, %{run_id: run, state: :started}} = Schedules.get(good, opts)
    assert {:ok, %{result: :good}} = Continuum.await(run, 5_000, opts)

    assert {:ok, %{state: :scheduled, attempt: 1, input_error: :undecodable} = row} =
             Schedules.get(bad, opts)

    assert row.last_error =~ "undecodable"
    assert DateTime.compare(row.scheduled_at, due) == :gt
    repo.update_all(query, set: [attempt: 11, scheduled_at: due])

    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert {:ok, %{state: :failed, attempt: 12}} = Schedules.get(bad, opts)
    assert {:ok, 0} = ScheduleRunner.dispatch_once(opts)
  end

  test "UTC times preserve their instant and use six fractional digits", %{repo: repo, opts: opts} do
    for at <- [
          ~U[2026-10-01 12:00:00Z],
          ~U[2026-10-01 12:00:00.123Z],
          ~U[2026-10-01 12:00:00.123456Z]
        ] do
      expected = at |> DateTime.to_unix(:microsecond) |> DateTime.from_unix!(:microsecond)
      assert {:ok, id} = Continuum.schedule_at(Flow, nil, at, opts)
      assert {:ok, %{scheduled_at: ^expected}} = Schedules.get(id, opts)

      multi = Continuum.Multi.schedule_at(Ecto.Multi.new(), :work, Flow, nil, at, opts)
      tx_opts = if repo == SQLiteRepo, do: [mode: :immediate], else: []
      assert {:ok, %{work: multi_id}} = repo.transaction(multi, tx_opts)
      assert {:ok, %{scheduled_at: ^expected}} = Schedules.get(multi_id, opts)

      assert {:ok, recurring} =
               Continuum.schedule_every(
                 Flow,
                 nil,
                 1_000,
                 [starts_at: at, missed: :skip, overlap: :allow] ++ opts
               )

      assert {:ok, %{next_occurrence_at: ^expected}} = Schedules.get_recurring(recurring, opts)
    end
  end
end
