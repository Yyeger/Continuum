defmodule Continuum.Runtime.CancellationFailoverTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query
  alias Continuum.Runtime.{ActivityWorker, Dispatcher, Instance, SQL}
  alias Continuum.Runtime.ActivityWorker.Dispatcher, as: ActivityDispatcher
  alias Continuum.Schema.{ActivityTask, Event, Run, Timer}
  alias Continuum.Test
  alias Continuum.Test.ImpureProbe

  defmodule Flow do
    use Continuum.Workflow
    def run(input), do: input
  end

  defmodule Charge do
    use Continuum.Activity

    def run(probe) do
      ImpureProbe.notify(probe, {:executed, probe})
      probe
    end
  end

  defmodule ChargeFlow do
    use Continuum.Workflow
    def run(probe), do: activity(Charge.run(probe), idempotency_key: probe)
  end

  setup %{repo: repo} do
    if repo == Continuum.Test.Repo do
      owner = Ecto.Adapters.SQL.Sandbox.start_owner!(repo, shared: true)
      on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(owner) end)
    else
      Continuum.Test.SQLiteCase.reset!()
    end

    children =
      Continuum.children(
        name: __MODULE__,
        repo: repo,
        recovery: false,
        dispatcher: false,
        activity_dispatcher: false,
        schedule_runner: false,
        timer_wheel: false,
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
    %{instance: instance, journal: Instance.journal(instance), opts: [instance: instance]}
  end

  test "an expired owner's cancellation takes priority over ready work and a future timer",
       %{repo: repo, instance: instance, journal: journal, opts: opts} do
    id = Ecto.UUID.generate()
    future = DateTime.add(DateTime.utc_now(), 30, :day)
    run = from(r in Run, where: r.id == ^id)

    assert {:ok, lease} =
             journal.start_run(instance, id, Flow, :historical,
               namespace: "billing",
               lease: [owner: "legacy", ttl_seconds: 30]
             )

    repo.insert!(%Timer{id: Ecto.UUID.generate(), run_id: id, owner_seq: 0, fires_at: future})

    repo.update_all(run,
      set: [
        state: "suspended",
        next_wakeup_at: future,
        workflow: "Retired.Workflow" <> Ecto.UUID.generate(),
        input: unreadable_input()
      ]
    )

    assert {:error, :owned_elsewhere} = Continuum.cancel(id, [namespace: "billing"] ++ opts)
    assert {:ok, 0} = Dispatcher.dispatch_once(opts)
    assert repo.get!(Run, id).lease_token == lease.token

    ready = Ecto.UUID.generate()
    :ok = journal.start_run(instance, ready, Flow, :available)
    repo.update_all(run, set: [lease_expires_at: DateTime.add(DateTime.utc_now(), -60)])

    assert {:ok, 1} = Dispatcher.dispatch_once([batch_size: 1] ++ opts)
    assert %{state: "cancelled", lease_token: nil, next_wakeup_at: nil} = repo.get!(Run, id)
    assert repo.get_by!(Timer, run_id: id).fired
    refute repo.exists?(from(e in Event, where: e.run_id == ^id))
    assert %{state: "running", lease_token: nil} = repo.get!(Run, ready)
  end

  test "an unreadable claim cannot block another cancellation or a runnable peer",
       %{repo: repo, instance: instance, journal: journal, opts: opts} do
    [bad, ready, cancelled] =
      for input <- [:historic, :available, :cancel] do
        id = Ecto.UUID.generate()
        :ok = journal.start_run(instance, id, Flow, input)
        id
      end

    repo.update_all(from(r in Run, where: r.id in ^[bad, cancelled]),
      set: [input: unreadable_input()]
    )

    repo.update_all(from(r in Run, where: r.id == ^cancelled),
      set: [cancel_requested_at: DateTime.utc_now()]
    )

    assert {:ok, 3} = Dispatcher.dispatch_once(opts)
    assert repo.get!(Run, cancelled).state == "cancelled"
    assert {:ok, %{result: :available}} = Continuum.await(ready, 2_000, opts)

    assert %{state: "suspended", lease_token: nil, next_wakeup_at: %DateTime{}} =
             repo.get!(Run, bad)

    assert {:ok, 0} = Dispatcher.dispatch_once(opts)
  end

  test "a live run lease cannot authorize activity work during pending cancellation",
       %{repo: repo, instance: instance, opts: opts} = ctx do
    {task, _probe} = schedule_charge(ctx)
    assert :ok = Test.crash!(task.run_id, opts)
    assert {:error, :owned_elsewhere} = Continuum.cancel(task.run_id, opts)
    assert {:ok, 0} = ActivityDispatcher.dispatch_once(opts)

    assert {:ok, 0} =
             ActivityDispatcher.dispatch_once(
               instance: %{instance | activity_executor: {:oban, []}}
             )

    assert :ok = Test.expire_lease!(task.run_id, opts)

    # Try the individual Oban claim between rotation and cancellation.
    listen([:continuum, :dispatcher, :claimed], fn ->
      ActivityDispatcher.claim_one(instance, task.id, 1, "late-worker")
    end)

    assert {:ok, 1} = Dispatcher.dispatch_once(opts)
    assert_received {:during_dispatch, :not_available}
    assert repo.get!(Run, task.run_id).state == "cancelled"
    assert %{state: "discarded", attempt: 1} = repo.get!(ActivityTask, task.id)
    refute_received {:executed, _}
  end

  test "a cancellation between claim and worker startup releases the unstarted attempt",
       %{repo: repo, instance: instance, opts: opts} = ctx do
    {task, _probe} = schedule_charge(ctx)
    assert :ok = Test.crash!(task.run_id, opts)
    assert {:ok, claimed} = ActivityDispatcher.claim_one(instance, task.id, 1, "late-worker")
    assert {:error, :owned_elsewhere} = Continuum.cancel(task.run_id, opts)

    listen([:continuum, :activity, :started], fn -> :started end)
    assert :ok = ActivityWorker.execute(claimed)
    refute_received {:during_dispatch, :started}
    refute_received {:executed, _}
    assert %{state: "available", lease_owner: nil, attempt: 1} = repo.get!(ActivityTask, task.id)
  end

  test "a cancellation during startup is checked again before the activity body",
       %{repo: repo, instance: instance, opts: opts} = ctx do
    {task, _probe} = schedule_charge(ctx)
    assert :ok = Test.crash!(task.run_id, opts)
    assert {:ok, claimed} = ActivityDispatcher.claim_one(instance, task.id, 1, "late-worker")

    listen([:continuum, :activity, :started], fn -> Continuum.cancel(task.run_id, opts) end)
    assert :ok = ActivityWorker.execute(claimed)
    assert_received {:during_dispatch, {:error, :owned_elsewhere}}
    refute_received {:executed, _}
    assert %{state: "available", lease_owner: nil, attempt: 1} = repo.get!(ActivityTask, task.id)
    assert :not_available = ActivityDispatcher.claim_one(instance, task.id, 1, "another-worker")
  end

  test "unreadable tasks back off without costing peers their only attempt",
       %{repo: repo, opts: opts} = ctx do
    {bad, bad_probe} = schedule_charge(ctx)
    {good, good_probe} = schedule_charge(ctx)
    bad_row = from(t in ActivityTask, where: t.id == ^bad.id)
    repo.update_all(bad_row, set: [mfa: unreadable_input()])

    assert {:ok, 1} = ActivityDispatcher.dispatch_once(opts)
    assert {:ok, %{result: ^good_probe}} = Continuum.await(good.run_id, 2_000, opts)
    assert_received {:executed, ^good_probe}
    assert %{state: "completed", attempt: 1} = repo.get!(ActivityTask, good.id)
    assert_deferred(repo, bad.id)
    assert {:ok, 0} = ActivityDispatcher.dispatch_once(opts)
    refute_received {:executed, _}

    # A node with a readable payload can still execute the original attempt.
    repo.update_all(bad_row, set: [mfa: bad.mfa, available_at: bad.available_at])
    assert {:ok, 1} = ActivityDispatcher.dispatch_once(opts)
    assert {:ok, %{result: ^bad_probe}} = Continuum.await(bad.run_id, 2_000, opts)
    assert_received {:executed, ^bad_probe}
    assert %{state: "completed", attempt: 1} = repo.get!(ActivityTask, bad.id)
    refute_received {:executed, _}
  end

  test "an unreadable individual Oban claim is released without consuming an attempt",
       %{repo: repo, instance: instance} = ctx do
    {task, _probe} = schedule_charge(ctx)

    repo.update_all(from(t in ActivityTask, where: t.id == ^task.id),
      set: [mfa: unreadable_input()]
    )

    assert :not_available = ActivityDispatcher.claim_one(instance, task.id, 1, "oban")
    assert_deferred(repo, task.id)
  end

  defp schedule_charge(%{repo: repo, instance: instance, opts: opts}) do
    probe = ImpureProbe.register()
    {:ok, id} = Continuum.start(ChargeFlow, probe, opts)
    [{pid, _}] = Registry.lookup(instance.registry, id)
    assert :sys.get_state(pid).status == :suspended
    {repo.get_by!(ActivityTask, run_id: id), probe}
  end

  defp assert_deferred(repo, id) do
    assert %{state: "available", attempt: 1, lease_owner: nil, lease_expires_at: nil} =
             task = repo.get!(ActivityTask, id)

    assert DateTime.compare(task.available_at, SQL.now(repo)) == :gt
  end

  defp listen(event, callback) do
    ref = make_ref()

    :ok =
      :telemetry.attach(
        ref,
        event,
        fn _, _, _, pid -> send(pid, {:during_dispatch, callback.()}) end,
        self()
      )

    on_exit(fn -> :telemetry.detach(ref) end)
  end

  defp unreadable_input do
    name = "retired_input_" <> Ecto.UUID.generate()
    <<131, 119, byte_size(name), name::binary>>
  end
end
