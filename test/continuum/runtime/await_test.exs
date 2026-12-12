defmodule Continuum.Runtime.AwaitTest do
  use Continuum.Test.DataCase, async: false

  alias Continuum.Runtime.Journal.InMemory
  alias Continuum.Runtime.Journal.Postgres
  alias Continuum.Runtime.Lease
  alias Continuum.Schema.{ActivityTask, Event, Run, Signal, Timer}

  defmodule SilentJournal do
    def get_run(_instance, run_id) do
      {owner, run} = Agent.get(__MODULE__, & &1)
      send(owner, {:polled, run_id, run.state})
      run
    end
  end

  test "an infinite await notices a custom journal transition without PubSub" do
    owner = self()
    id = Ecto.UUID.generate()

    start_supervised!({Agent, fn -> {owner, %{state: :running}} end}, id: SilentJournal)
    |> then(&Process.register(&1, SilentJournal))

    waiter = Task.async(fn -> Continuum.await(id, :infinity, journal: SilentJournal) end)
    assert_receive {:polled, ^id, :running}
    Agent.update(SilentJournal, fn _ -> {owner, %{state: :completed, result: 42}} end)
    assert {:ok, %{run_id: ^id, result: 42}} = Task.await(waiter, 1_000)
  end

  defmodule SomeWorkflow do
    @moduledoc false

    def __continuum_workflow__ do
      %{
        module: __MODULE__,
        entrypoint: __MODULE__,
        version: 1,
        version_hash: :crypto.hash(:sha256, "await-test")
      }
    end
  end

  setup do
    InMemory.reset()
    Repo.delete_all(Signal)
    Repo.delete_all(Timer)
    Repo.delete_all(ActivityTask)
    Repo.delete_all(Event)
    Repo.delete_all(Run)
    :ok
  end

  test "await/3 wakes from an in-memory run_finished broadcast" do
    run_id = Ecto.UUID.generate()
    :ok = InMemory.start_run(Continuum.Runtime.Instance.default(), run_id, SomeWorkflow, %{})

    waiter = Task.async(fn -> Continuum.await(run_id, 1_000, journal: InMemory) end)
    assert Task.yield(waiter, 25) == nil

    :ok = InMemory.complete!(Continuum.Runtime.Instance.default(), run_id, {:ok, 123}, nil)

    assert {:ok, {:ok, %{run_id: ^run_id, state: :completed, result: {:ok, 123}}}} =
             Task.yield(waiter, 250)
  end

  test "failed runs have the same public shape through broadcast and polling" do
    instance = Continuum.Runtime.Instance.default()
    broadcast_id = Ecto.UUID.generate()
    polled_id = Ecto.UUID.generate()
    stacktrace = [{SomeWorkflow, :run, 1, [file: ~c"workflow.ex", line: 12]}]

    :ok = InMemory.start_run(instance, broadcast_id, SomeWorkflow, %{})
    waiter = Task.async(fn -> Continuum.await(broadcast_id, 1_000, journal: InMemory) end)
    assert Task.yield(waiter, 25) == nil
    :ok = InMemory.fail!(instance, broadcast_id, {:error, :boom, stacktrace}, nil)

    assert {:ok,
            {:error,
             %{
               state: :failed,
               error: %Continuum.RunFailure{kind: :error, reason: :boom}
             }}} = Task.yield(waiter, 250)

    :ok = InMemory.start_run(instance, polled_id, SomeWorkflow, %{})
    :ok = InMemory.fail!(instance, polled_id, {:error, :boom, stacktrace}, nil)

    assert {:error, %{state: :failed, error: %Continuum.RunFailure{kind: :error, reason: :boom}}} =
             Continuum.await(polled_id, 250, journal: InMemory)

    assert %{error_stacktrace: ^stacktrace} = InMemory.get_run(instance, polled_id)
  end

  test "await/3 wakes from Postgres cancel_run!/2 broadcast" do
    run_id = Ecto.UUID.generate()
    :ok = Postgres.start_run(Continuum.Runtime.Instance.default(), run_id, SomeWorkflow, %{})
    assert {:ok, %Lease{token: token}} = Lease.acquire(run_id, owner: "await-test")

    waiter = Task.async(fn -> Continuum.await(run_id, 1_000, journal: Postgres) end)
    assert Task.yield(waiter, 25) == nil

    :ok = Phoenix.PubSub.subscribe(Continuum.PubSub, "continuum:run:#{run_id}")
    :ok = Postgres.cancel_run!(Continuum.Runtime.Instance.default(), run_id, token)
    assert_receive {:run_finished, ^run_id, :cancelled, :cancelled}, 250

    assert {:ok, {:error, %{run_id: ^run_id, state: :cancelled, error: :cancelled}}} =
             Task.yield(waiter, 1_000)
  end
end
