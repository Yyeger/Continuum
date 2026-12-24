defmodule Continuum.Runtime.RunIdentityTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query
  alias Continuum.{Pruner, Test}
  alias Continuum.Runtime.{Dispatcher, Engine, Instance}
  alias Continuum.Schema.{Run, Signal}
  alias Continuum.Test.ImpureProbe

  defmodule Child do
    use Continuum.Workflow

    def run(input) do
      await(signal(:go))
      input
    end
  end

  defmodule Parent do
    use Continuum.Workflow

    def run(input) do
      child = start_child(Child, input, id: "child")
      await_child(child)
    end
  end

  defmodule Validator do
    def validate(probe), do: ImpureProbe.notify_and_block(probe, :validating, :ok)
  end

  defmodule Current do
    use Continuum.Workflow, version: 2, signals: [go: :integer]
    def run(_), do: await(signal(:go))
  end

  defmodule Previous do
    use Continuum.Workflow,
      workflow: Current,
      version: 1,
      signals: [go: {Validator, :validate}, advance: :any]

    def run(:upgrade) do
      await(signal(:advance))
      continue_as_new(:waiting)
    end

    def run(_), do: await(signal(:go))
  end

  setup %{repo: repo} do
    if repo == Test.Repo do
      owner = Ecto.Adapters.SQL.Sandbox.start_owner!(repo, shared: true)
      on_exit(fn -> Ecto.Adapters.SQL.Sandbox.stop_owner(owner) end)
    else
      Test.SQLiteCase.reset!()
    end

    children =
      Continuum.children(
        name: __MODULE__,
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
      id: __MODULE__,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
      type: :supervisor
    })

    instance = Instance.lookup(__MODULE__)
    on_exit(fn -> Instance.register(%{instance | repo: nil}) end)
    %{instance: instance, opts: [instance: instance, namespace: "one"]}
  end

  test "a stale child cannot adopt a new start in the same or another namespace",
       %{repo: repo, instance: instance, opts: opts} do
    for namespace <- ["one", "two"] do
      # Exercise both sides of the exclusion cap without 256 extra engines.
      if namespace == "two" do
        for n <- 1..256, do: Registry.register(instance.registry, {:other, n}, nil)
      end

      {:ok, root} = Continuum.start(Parent, :original, opts)
      settle(instance, root)
      child = repo.get_by!(Run, parent_run_id: root).id
      :ok = Test.drive_until_state(child, [:suspended], opts)
      old = settle(instance, child)
      old_state = :sys.get_state(old)
      :ok = Continuum.cancel(root, opts)
      prune(repo, child)
      prune(repo, root)
      assert Process.alive?(old)

      next = Keyword.put(opts, :namespace, namespace)
      {:ok, ^root} = Continuum.start(Parent, :replacement, [run_id: root] ++ next)
      settle(instance, root)
      assert repo.get_by!(Run, parent_run_id: root).id == child
      assert {:ok, 1} = Dispatcher.dispatch_once(next)
      fresh = settle(instance, child)
      refute fresh == old
      refute Process.alive?(old)
      refute :sys.get_state(fresh).start_id == old_state.start_id

      assert {:error, :stale_lease} =
               Engine.adopt_lease(fresh, child, old_state.lease_owner, old_state.lease_token)

      assert :ok = Continuum.signal(child, :go, true, next)
      assert {:ok, %{result: :replacement}} = Test.drive(root, next)

      assert %{namespace: ^namespace, input: :replacement, result: :replacement} =
               Instance.journal(instance).get_run(instance, child)
    end
  end

  test "a blocked stale engine cannot strand a new start for the full lease TTL",
       %{repo: repo, instance: instance, opts: opts} do
    {:ok, root} = Continuum.start(Parent, :original, opts)
    settle(instance, root)
    child = repo.get_by!(Run, parent_run_id: root).id
    :ok = Test.drive_until_state(child, [:suspended], opts)
    old = settle(instance, child)
    :ok = Continuum.cancel(root, opts)
    prune(repo, child)
    prune(repo, root)
    {:ok, ^root} = Continuum.start(Parent, :replacement, [run_id: root] ++ opts)
    settle(instance, root)

    :sys.suspend(old)

    try do
      assert {:ok, 1} = Dispatcher.dispatch_once(opts)
      assert %{lease_token: nil, lease_owner: nil} = repo.get!(Run, child)
    after
      :sys.resume(old)
    end

    assert {:ok, 1} = Dispatcher.dispatch_once(opts)
    refute settle(instance, child) == old
    assert :ok = Continuum.signal(child, :go, true, opts)
    assert {:ok, %{result: :replacement}} = Test.drive(root, opts)
  end

  test "public starts cannot supply resume options to take over a queued run",
       %{instance: instance, repo: repo, opts: opts} do
    id = Ecto.UUID.generate()
    :ok = Instance.journal(instance).start_run(instance, id, Child, :queued, namespace: "one")
    supplied = [run_id: id, namespace: "two", resume: true, start_id: Ecto.UUID.bingenerate()]
    assert {:error, _} = Continuum.start(Child, :replacement, supplied ++ opts)
    assert %{lease_token: nil, namespace: "one"} = repo.get!(Run, id)
    assert {:ok, 1} = Dispatcher.dispatch_once(opts)
    settle(instance, id)
    assert :ok = Continuum.signal(id, :go, true, opts)
    assert {:ok, %{result: :queued}} = Test.drive(id, opts)
  end

  test "in-flight signal validation cannot authorize a replacement even with an identical contract",
       %{repo: repo, instance: instance, opts: opts} do
    for replacement <- [Current, Previous] do
      {:ok, root} = Continuum.start(Previous, :waiting, opts)
      settle(instance, root)
      caller = paused_delivery(root, opts)
      :ok = Continuum.cancel(root, opts)
      prune(repo, root)

      {:ok, ^root} = Continuum.start(replacement, :waiting, [run_id: root] ++ opts)
      settle(instance, root)
      send(caller.pid, :continue)
      assert {:error, :not_found} = Task.await(caller)
      refute repo.exists?(from(s in Signal, where: s.run_id == ^root))
      assert :ok = Continuum.cancel(root, opts)
    end
  end

  test "a valid continuation changing version must validate against the successor",
       %{repo: repo, instance: instance, opts: opts} do
    {:ok, root} = Continuum.start(Previous, :upgrade, opts)
    settle(instance, root)
    caller = paused_delivery(root, opts)
    assert :ok = Continuum.signal(root, :advance, true, opts)
    :ok = Test.drive_until_state(root, [:completed], opts)
    next = repo.get_by!(Run, continued_from_run_id: root)
    assert next.version_hash == Current.__continuum_workflow__().version_hash
    send(caller.pid, :continue)
    assert {:error, {:invalid_signal_payload, :go, {:expected, :integer}}} = Task.await(caller)
    assert {:ok, :delivered} = Continuum.signal_unique(root, :go, 42, "key", opts)
    assert {:ok, %{result: 42}} = Test.drive(root, opts)
  end

  test "scoped infinite and finite awaits recover a missed completion notification",
       %{instance: instance, opts: opts} do
    journal = Instance.journal(instance)
    id = Ecto.UUID.generate()

    {:ok, lease} =
      journal.start_run(instance, id, Child, :waiting,
        namespace: "one",
        lease: [owner: "writer", ttl_seconds: 30]
      )

    waiters =
      for timeout <- [:infinity, 30_000] do
        waiter = Task.async(fn -> Continuum.await(id, timeout, opts) end)

        assert Enum.any?(1..100, fn _ ->
                 Process.sleep(5)

                 Process.info(waiter.pid, :current_function) ==
                   {:current_function, {Engine, :await_run_finished, 4}}
               end)

        waiter
      end

    :ok = journal.complete!(%{instance | pubsub: __MODULE__.Offline}, id, :done, lease.token)
    for waiter <- waiters, do: assert({:ok, %{result: :done}} = Task.await(waiter, 2_000))
  end

  defp paused_delivery(root, opts) do
    probe = ImpureProbe.register()
    caller = Task.async(fn -> Continuum.signal_unique(root, :go, probe, "key", opts) end)
    assert_receive {:validating, pid}, 1_000
    assert caller.pid == pid
    caller
  end

  defp settle(instance, id) do
    [{pid, _}] = Registry.lookup(instance.registry, id)
    assert :sys.get_state(pid).status == :suspended
    pid
  end

  defp prune(repo, id) do
    past = DateTime.add(DateTime.utc_now(), -1, :day)
    assert %DateTime{} = repo.get!(Run, id).completed_at
    # The pruning cutoff uses the database clock. Age both timestamps so
    # sub-second skew against the worker clock cannot hide the fixture.
    repo.update_all(from(r in Run, where: r.id == ^id),
      set: [retention_until: past, completed_at: past]
    )

    assert {:ok, %{run_ids: [^id]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
  end
end
