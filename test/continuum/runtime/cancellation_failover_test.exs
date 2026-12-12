defmodule Continuum.Runtime.CancellationFailoverTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query
  alias Continuum.Runtime.{Dispatcher, Instance}
  alias Continuum.Schema.{Event, Run, Timer}

  defmodule Flow do
    use Continuum.Workflow
    def run(input), do: input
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

  defp unreadable_input do
    name = "retired_input_" <> Ecto.UUID.generate()
    <<131, 119, byte_size(name), name::binary>>
  end
end
