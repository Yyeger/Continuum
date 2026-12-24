defmodule Continuum.Test.WebhookCase do
  @moduledoc false

  defmodule Flow do
    @moduledoc false
    use Continuum.Workflow, signals: [paid: :integer, cancelled: :atom, failed: :map]

    def run(:roll) do
      {:paid, amount} = await_any([:paid, :failed])
      continue_as_new({:next, amount})
    end

    def run({:next, amount}), do: {amount, await_any([:paid, :cancelled])}

    def run(:order), do: await_any([:paid, :cancelled, :failed], timeout: minutes(10))
  end

  import Ecto.Query
  import ExUnit.Assertions
  import ExUnit.Callbacks
  alias Continuum.Multi
  alias Continuum.Runtime.{Dispatcher, Instance, Recovery, SignalRouter}
  alias Continuum.Schema.{Run, Signal, Timer}

  # Use independent connections on both backends. On PostgreSQL the cluster
  # suite runs without the SQL Sandbox so we can exercise real commits.
  defmacro __using__(opts) do
    quote do
      setup do
        Continuum.Test.WebhookCase.setup_runtime(unquote(opts[:repo]))
      end

      test "commit wakes only after the business write, rollback frees the delivery ID",
        do: Continuum.Test.WebhookCase.commit_and_rollback()

      test "committed signal survives a crash before any local wake and concurrent retries",
        do: Continuum.Test.WebhookCase.crash_and_recover()

      test "the wheel respects the oldest eligible row and leaves the other candidate queued",
        do: Continuum.Test.WebhookCase.queued_winner()

      test "a row arriving after the recorded deadline remains pending",
        do: Continuum.Test.WebhookCase.late_delivery()

      test "one shared timeout is replayable and cancellation leaves no active timer",
        do: Continuum.Test.WebhookCase.timeout_and_cancel()

      test "concurrent deliveries converge across continue_as_new and preserve the original payload",
        do: Continuum.Test.WebhookCase.concurrent_retries()

      test "delivery rejects invalid keys, namespaces, contracts and repos before inserting",
        do: Continuum.Test.WebhookCase.validation()
    end
  end

  def setup_runtime(repo) do
    name = __MODULE__

    children =
      Continuum.children(
        name: name,
        repo: repo,
        workflow_modules: [Flow],
        recovery: false,
        dispatcher: false,
        activity_dispatcher: false,
        timer_wheel: false,
        schedule_runner: false,
        signal_router: false,
        snapshotter: false,
        version_registry: false
      )

    start_supervised!(%{
      id: name,
      type: :supervisor,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]}
    })

    repo.query!("CREATE TABLE IF NOT EXISTS webhook_payments (id text PRIMARY KEY)")
    repo.query!("DELETE FROM webhook_payments")
    on_exit(fn -> Instance.register(%{Instance.lookup(name) | repo: nil}) end)
    :ok
  end

  defp start_order(input \\ :order) do
    {:ok, id} = Continuum.start(Flow, input, instance: __MODULE__, namespace: "shop")
    eventually(fn -> repo().get!(Run, id).state == "suspended" end)
    id
  end

  defp eventually(check, attempts \\ 200)
  defp eventually(check, 0), do: assert(check.())

  defp eventually(check, n) do
    unless check.() do
      Process.sleep(10)
      eventually(check, n - 1)
    end
  end

  defp signal(id, name, payload, key) do
    Multi.signal(Ecto.Multi.new(), :notify, id, name, payload,
      instance: __MODULE__,
      namespace: "shop",
      delivery_id: key
    )
  end

  defp transaction_opts,
    do: if(Continuum.Runtime.SQL.sqlite?(repo()), do: [mode: :immediate], else: [])

  defp repo, do: Instance.lookup(__MODULE__).repo

  defp test_opts,
    do: [instance: __MODULE__, journal: Instance.journal(Instance.lookup(__MODULE__))]

  defp history(id), do: Continuum.Test.history(id, test_opts())

  defp assert_replay(id, result) do
    assert {:ok, %{state: :completed, result: ^result}} =
             Continuum.await(id, 3_000, instance: __MODULE__)

    events = history(id)
    assert [%{type: :signal_awaited}, %{seq: 1}] = events
    assert {:ok, ^result} = Continuum.Test.replay(Flow, :order, events)
    hash = Flow.__continuum_workflow__().version_hash
    assert {:ok, snapshot} = Continuum.Snapshot.compact(id, hash, events)
    assert snapshot.through_seq == 1
    assert {:ok, ^result} = Continuum.Test.replay(Flow, :order, [], snapshot: snapshot)
    assert repo().one!(Timer).fired
  end

  def commit_and_rollback do
    id = start_order()
    [{engine, _}] = Registry.lookup(Instance.lookup(__MODULE__).registry, id)
    :ok = :sys.suspend(engine)

    multi =
      Ecto.Multi.new()
      |> Ecto.Multi.run(:payment, fn repo, _ ->
        repo.query!("INSERT INTO webhook_payments VALUES ('p-42')")
        {:ok, %{run_id: id, amount: 42, event: "p-42"}}
      end)
      |> Multi.signal(:notify, & &1.payment.run_id, :paid, & &1.payment.amount, fn changes ->
        [delivery_id: changes.payment.event, instance: __MODULE__, namespace: "shop"]
      end)
      |> Ecto.Multi.run(:before_commit, fn _, _ ->
        refute {:"$gen_cast", :wake} in elem(Process.info(engine, :messages), 1)
        {:ok, :ready}
      end)

    try do
      failed = Ecto.Multi.run(multi, :later, fn _, _ -> {:error, :reject} end)
      assert {:error, :later, :reject, %{notify: :delivered}} = Multi.transaction(failed, repo())
      assert repo().query!("SELECT * FROM webhook_payments").rows == []
      refute repo().exists?(Signal)
      refute {:"$gen_cast", :wake} in elem(Process.info(engine, :messages), 1)

      assert {:ok, %{notify: :delivered}} = Multi.transaction(multi, repo())
      assert repo().query!("SELECT * FROM webhook_payments").rows == [["p-42"]]
      assert {:"$gen_cast", :wake} in elem(Process.info(engine, :messages), 1)
    after
      :sys.resume(engine)
    end

    assert_replay(id, {:paid, 42})

    assert {:error, :notify, :run_terminal, %{}} =
             Multi.transaction(signal(id, :paid, 43, "other"), repo())
  end

  def crash_and_recover do
    id = start_order()
    multi = signal(id, :paid, 77, "charge")
    assert {:ok, %{notify: :delivered}} = repo().transaction(multi, transaction_opts())
    assert :ok = Continuum.Test.crash!(id, instance: __MODULE__)
    assert [%{type: :signal_awaited}] = history(id)

    results =
      Task.async_stream(1..4, fn _ -> Multi.transaction(multi, repo()) end) |> Enum.to_list()

    assert Enum.all?(results, &match?({:ok, {:ok, %{notify: :duplicate}}}, &1))
    assert repo().aggregate(Signal, :count) == 1
    :ok = Continuum.Test.expire_lease!(id, instance: __MODULE__)
    assert {:ok, %{runs: 1}} = Recovery.recover_once(instance: __MODULE__)
    assert {:ok, 1} = Dispatcher.dispatch_once(instance: __MODULE__)
    assert_replay(id, {:paid, 77})
  end

  def queued_winner do
    id = start_order()
    assert {:ok, _} = repo().transaction(signal(id, :cancelled, :buyer, "a"), transaction_opts())
    assert {:ok, _} = repo().transaction(signal(id, :paid, 40, "b"), transaction_opts())
    assert {:suspended, _} = Continuum.Test.replay(Flow, :order, history(id))
    refute repo().exists?(from(s in Signal, where: s.delivered))
    assert :ok = Continuum.Test.fire_timer(id, test_opts())
    assert_replay(id, {:cancelled, :buyer})
    assert %Signal{name: "paid"} = repo().one!(from(s in Signal, where: not s.delivered))
  end

  def late_delivery do
    id = start_order()
    [wait] = history(id)
    assert {:ok, _} = repo().transaction(signal(id, :paid, 42, "late"), transaction_opts())
    # Model a late webhook while the timer wheel is down, without a wall-clock sleep.
    repo().update_all(Signal, set: [inserted_at: DateTime.add(wait.timeout_at, 1, :second)])
    assert :ok = Continuum.Test.fire_timer(id, test_opts())
    assert_replay(id, :timeout)
    refute repo().one!(Signal).delivered
  end

  def timeout_and_cancel do
    id = start_order()
    assert repo().aggregate(Timer, :count) == 1
    assert :ok = Continuum.Test.fire_timer(id, test_opts())
    assert_replay(id, :timeout)
    assert {:error, :no_pending_timer} = Continuum.Test.fire_timer(id, test_opts())
    second = start_order()
    assert :ok = Continuum.cancel(second, instance: __MODULE__)
    refute repo().exists?(from(t in Timer, where: t.run_id == ^second and not t.fired))
  end

  def concurrent_retries do
    root = start_order(:roll)

    results =
      1..4
      |> Task.async_stream(fn n ->
        multi = signal(root, :paid, n, "payment")
        {:ok, %{notify: status}} = repo().transaction(multi, transaction_opts())
        {status, n}
      end)
      |> Enum.map(fn {:ok, pair} -> pair end)
      |> Enum.sort()

    assert [{:delivered, amount}, {:duplicate, _}, {:duplicate, _}, {:duplicate, _}] = results
    assert :ok = SignalRouter.catch_up_once(instance: __MODULE__)
    eventually(fn -> repo().get!(Run, root).state == "completed" end)

    assert {:ok, %{notify: :duplicate}} =
             Multi.transaction(signal(root, :paid, 99, "payment"), repo())

    assert {:ok, %{notify: :delivered}} =
             Multi.transaction(signal(root, :cancelled, :buyer, "payment"), repo())

    assert {:ok, 1} = Dispatcher.dispatch_once(instance: __MODULE__)

    assert {:ok, %{result: {^amount, {:cancelled, :buyer}}}} =
             Continuum.await(root, 3_000, instance: __MODULE__)

    assert repo().aggregate(Signal, :count) == 2
  end

  def validation do
    id = start_order()

    for {multi, reason} <- [
          {signal(id, :paid, 1, nil), :delivery_id_required},
          {signal(id, :paid, 1, <<0>>), :invalid_delivery_id},
          {signal(id, :unknown, 1, "key"), {:undeclared_signal, :unknown}},
          {signal(id, :paid, :wrong, "key"),
           {:invalid_signal_payload, :paid, {:expected, :integer}}},
          {Multi.signal(Ecto.Multi.new(), :notify, id, :paid, 1,
             instance: __MODULE__,
             namespace: "elsewhere",
             delivery_id: "key"
           ), :not_found},
          {Multi.signal(Ecto.Multi.new(), :notify, id, :paid, 1,
             instance: %{Instance.lookup(__MODULE__) | repo: OtherRepo},
             delivery_id: "key"
           ), :repo_mismatch}
        ] do
      assert {:error, :notify, ^reason, %{}} = Multi.transaction(multi, repo())
    end

    refute repo().exists?(Signal)
    :ok = Continuum.cancel(id, instance: __MODULE__)
  end
end
