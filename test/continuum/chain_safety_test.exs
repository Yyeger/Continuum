defmodule Continuum.ChainSafetyTest do
  use ExUnit.Case,
    async: false,
    parameterize: [
      %{repo: Continuum.Test.Repo},
      %{repo: Continuum.Test.SQLiteRepo, sqlite: true}
    ]

  import Ecto.Query

  alias Continuum.{ActivityOperations, Pruner, Snapshot, Test}
  alias Continuum.Runtime.Instance
  alias Continuum.Runtime.Journal.Postgres

  alias Continuum.Schema.{
    ActivityOperation,
    ActivityResult,
    ActivityTask,
    Event,
    Run,
    RunIngressKey,
    Signal
  }

  defmodule Echo do
    use Continuum.Workflow, version: 1

    def run({:next, value}), do: continue_as_new(value)
    def run(:fail), do: raise("child failed")
    def run(:cancel), do: await(signal(:cancel_me))
    def run(value), do: value
  end

  defmodule Payment do
    use Continuum.Activity
    def charge(_), do: :paid

    def lookup(key) do
      Continuum.Test.ImpureProbe.notify(key, {:lookup, key})
      nil
    end
  end

  defmodule Charge do
    use Continuum.Workflow
    def run({:lookup, key}), do: activity(Payment.lookup(key), idempotency_key: key)
    def run(key), do: activity(Payment.charge(key), idempotency_key: key)
  end

  defmodule Handoff do
    use Continuum.Workflow

    def run({:next, %Continuum.ChildRef{} = child}) do
      await(signal(:collect))
      await_child(child)
    end

    def run(input) do
      child = start_child(Echo, input)
      await(signal(:advance))
      continue_as_new({:next, child})
    end
  end

  defmodule Parent do
    use Continuum.Workflow, version: 1

    def run(value) do
      ref = start_child(Echo, value, id: "child")
      await(signal(:ready))
      {:received, await_child(ref)}
    end
  end

  defmodule Wait do
    use Continuum.Workflow, version: 1

    def run(:root), do: continue_as_new(:middle)
    def run(:middle), do: continue_as_new(:second)

    def run(:first) do
      await(signal(:next))
      continue_as_new(:second)
    end

    def run(:second), do: await(signal(:done))
  end

  defmodule Dependency do
    use Continuum.Activity

    def run(_value) do
      if Agent.get(__MODULE__, & &1), do: raise("unavailable")
      :ok
    end
  end

  defmodule RetryParent do
    use Continuum.Workflow, version: 1

    def run({:twice, input}) do
      ref = start_child(Echo, input, id: "child")
      await(signal(:ready))
      result = await_child(ref)
      :ok = activity(Dependency.run(result))
      {:twice, result, await_child(ref)}
    end

    def run(:consumed) do
      ref = start_child(Echo, :consumed, id: "child")
      await(signal(:ready))
      result = await_child(ref)
      :ok = activity(Dependency.run(result))
      {:received, result}
    end

    def run(value) do
      ref = start_child(Echo, value, id: "child")
      await(signal(:ready))
      :ok = activity(Dependency.run(value))
      {:received, await_child(ref)}
    end
  end

  defmodule RetryThenContinue do
    use Continuum.Workflow

    def run(:first) do
      value = await(signal(:next))
      :ok = activity(Dependency.run(value))
      continue_as_new(:second)
    end

    def run(:second), do: await(signal(:done))
  end

  defmodule RetryHandoff do
    use Continuum.Workflow

    def run({:next, %{children: [ref]}, mode}) do
      if mode == :consumed, do: await_child(ref)
      :ok = activity(Dependency.run(mode))
      await_child(ref)
    end

    def run(mode) do
      ref = start_child(Echo, :value)
      await(signal(:ready))
      continue_as_new({:next, %{children: [ref]}, mode})
    end
  end

  setup %{repo: repo} do
    if repo == Continuum.Test.Repo do
      :ok = Ecto.Adapters.SQL.Sandbox.checkout(repo)
      Ecto.Adapters.SQL.Sandbox.mode(repo, {:shared, self()})
      Enum.each([Signal, RunIngressKey, Run], &repo.delete_all/1)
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

    on_exit(fn -> Instance.register(%{Instance.lookup(name) | repo: nil}) end)
    %{opts: [instance: name]}
  end

  test "a stale plan cannot prune a predecessor or its delivery IDs after retry and continuation",
       %{repo: repo, opts: opts} do
    start_failing_dependency()
    {:ok, id} = Continuum.start(RetryThenContinue, :first, opts)
    assert {:ok, :delivered} = Continuum.signal_unique(id, :next, :value, "once", opts)
    assert {:error, %{state: :failed}} = Test.drive(id, opts)
    expire(repo, id)
    assert {:ok, %{run_ids: [^id]} = plan} = Pruner.plan(repo: repo, older_than_days: 1)

    Agent.update(Dependency, fn _ -> false end)
    task = repo.one!(from(t in ActivityTask, where: t.run_id == ^id))
    retry = [operator: "test", reason: "dependency recovered", execute: true] ++ opts
    assert {:ok, %{status: :executed}} = ActivityOperations.retry(task.id, retry)
    :ok = Test.drive_until_state(id, [:completed], opts)
    tail = successor(repo, id)
    :ok = Test.drive_until_state(tail, [:suspended], opts)
    expire(repo, id)

    assert {:error, :plan_changed} = Pruner.execute(plan, repo: repo)
    assert repo.get(Run, id)
    assert {:ok, :duplicate} = Continuum.signal_unique(id, :next, :retry, "once", opts)
    :ok = Continuum.signal(id, :done, :ok, opts)
    assert {:ok, %{run_id: ^tail, result: :ok}} = Test.drive(id, opts)
    expire(repo, id)
    assert {:error, :plan_changed} = Pruner.execute(plan, repo: repo)
    assert {:ok, %{run_count: 2}} = Pruner.plan(repo: repo)
  end

  test "pruning rechecks the exact original completion cutoff", %{repo: repo, opts: opts} do
    {:ok, id} = Continuum.start(Echo, :ok, opts)
    assert {:ok, %{result: :ok}} = Test.drive(id, opts)
    expire(repo, id)
    assert {:ok, %{run_ids: [^id]} = plan} = Pruner.plan(repo: repo, older_than_days: 5)

    repo.update_all(from(r in Run, where: r.id == ^id),
      set: [completed_at: plan.completed_before]
    )

    assert {:error, :plan_changed} = Pruner.execute(plan, repo: repo)
    assert repo.get!(Run, id).state == "completed"
  end

  test "archived root and predecessor IDs stay reserved until the last cycle is pruned",
       %{repo: repo, opts: opts} do
    {:ok, root} = Continuum.start(Wait, :root, opts)
    :ok = Test.drive_until_state(root, [:completed], opts)
    middle = successor(repo, root)
    :ok = Test.drive_until_state(middle, [:completed], opts)
    tail = successor(repo, middle)
    :ok = Test.drive_until_state(tail, [:suspended], opts)
    expire(repo, root)
    archive(repo)
    instance = Instance.lookup(opts[:instance])

    for id <- [root, middle] do
      refute repo.get(Run, id)
      start = [run_id: id, namespace: "unrelated", idempotency_key: "new"] ++ opts
      assert {:error, :already_exists} = Continuum.start(Echo, :new, start)
      assert {:error, :already_exists} = Postgres.start_run(instance, id, Echo, :new)
      multi = Continuum.Multi.enqueue(Ecto.Multi.new(), :run, Echo, :new, start)
      assert {:error, :run, :already_exists, _} = repo.transaction(multi, mode: :immediate)
      refute repo.get(Run, id)
      refute repo.exists?(RunIngressKey)
    end

    :ok = Continuum.signal(root, :done, :original, opts)
    assert {:ok, %{run_id: ^tail, result: :original}} = Test.drive(root, opts)
    expire(repo, root)
    assert {:ok, %{run_ids: [^tail]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
    assert {:ok, ^root} = Continuum.start(Echo, :new, [run_id: root] ++ opts)
    assert {:ok, %{result: :new}} = Test.drive(root, opts)
  end

  test "a retained ingress key reserves its run ID across workflows and namespaces",
       %{repo: repo, opts: opts} do
    keyed = [idempotency_key: "order-1"] ++ opts
    assert {:ok, id, :started} = Continuum.start_unique(Echo, :original, keyed)
    assert {:ok, %{result: :original}} = Test.drive(id, opts)
    expire(repo, id)
    assert {:ok, plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)

    assert {:error, :already_exists} = Continuum.start(Echo, :new, [run_id: id] ++ opts)

    assert {:error, :already_exists} =
             Continuum.start_unique(Wait, :second, [run_id: id] ++ keyed)

    for replacement <- [
          [idempotency_key: "new"],
          [namespace: "other", idempotency_key: "order-1"]
        ] do
      start = [run_id: id] ++ replacement ++ opts
      multi = Continuum.Multi.enqueue(Ecto.Multi.new(), :run, Echo, :new, start)
      assert {:error, :run, :already_exists, _} = repo.transaction(multi, mode: :immediate)
    end

    assert {:ok, ^id, :existing} = Continuum.start_unique(Echo, :ignored, keyed)
    refute repo.get(Run, id)
    assert [%RunIngressKey{run_id: ^id, idempotency_key: "order-1"}] = repo.all(RunIngressKey)
  end

  test "an activity result alone reserves the original ID unless explicitly deleted",
       %{repo: repo, opts: opts} do
    instance = Instance.lookup(opts[:instance])

    for policy <- [:keep, :delete] do
      key = Ecto.UUID.generate()
      {:ok, id} = Continuum.start(Charge, key, opts)
      assert {:ok, %{result: :paid}} = Test.drive(id, opts)
      assert repo.get_by!(ActivityResult, idempotency_key: key).run_id == id

      expire(repo, id)
      assert {:ok, plan} = Pruner.plan(repo: repo, idempotency_policy: policy)
      assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)

      case policy do
        :keep ->
          assert {:error, :already_exists} = Postgres.start_run(instance, id, Echo, :new)

          assert {:error, :already_exists} =
                   Continuum.start_unique(
                     Echo,
                     :new,
                     [run_id: id, idempotency_key: "new"] ++ opts
                   )

          refute repo.exists?(RunIngressKey)

        :delete ->
          assert :ok = Postgres.start_run(instance, id, Echo, :new)
      end
    end
  end

  test "an old activity result without an ingress key survives deletion of a replacement",
       %{repo: repo, opts: opts} do
    {:ok, id} = Continuum.start(Echo, :replacement, opts)
    assert {:ok, %{result: :replacement}} = Test.drive(id, opts)
    expire(repo, id)
    refute repo.exists?(RunIngressKey)

    original =
      repo.insert!(%ActivityResult{
        activity_module: Atom.to_string(Payment),
        idempotency_key: "payment",
        run_id: id,
        seq: 1,
        result: :erlang.term_to_binary(:paid),
        completed_at: DateTime.add(DateTime.utc_now(), -30, :day)
      })

    assert {:ok, plan} = Pruner.plan(repo: repo, idempotency_policy: :delete)
    assert {:error, :idempotency_conflict} = Pruner.execute(plan, repo: repo)
    assert repo.get!(Run, id).state == "completed"
    assert repo.one!(ActivityResult) == original
    assert {:ok, keep} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(keep, repo: repo)
    assert repo.one!(ActivityResult) == original
  end

  test "a matching task that reused an older cached result does not own it", %{
    repo: repo,
    opts: opts
  } do
    {:ok, id} = Continuum.start(Charge, "payment", opts)
    assert {:ok, %{result: :paid}} = Test.drive(id, opts)
    expire(repo, id)
    assert {:ok, plan} = Pruner.plan(repo: repo, idempotency_policy: :delete)

    result = repo.one!(ActivityResult)

    for fields <- [
          [task_id: Ecto.UUID.generate()],
          [task_id: nil, completed_at: DateTime.add(DateTime.utc_now(), -30, :day)],
          [
            task_id: result.task_id,
            completed_at: result.completed_at,
            idempotency_key: "unrelated"
          ],
          [idempotency_key: "payment", activity_module: "Elixir.Other"]
        ] do
      repo.update_all(ActivityResult, set: fields)
      assert {:error, :idempotency_conflict} = Pruner.execute(plan, repo: repo)
      assert repo.exists?(ActivityTask)
      assert repo.exists?(ActivityResult)
      assert repo.exists?(Event)
    end
  end

  test "a keyed nil result survives a cache hit and prunes with its original task",
       %{repo: repo, opts: opts} do
    key = Test.ImpureProbe.register()

    ids =
      for _ <- 1..2 do
        {:ok, id} = Continuum.start(Charge, {:lookup, key}, opts)
        assert {:ok, %{result: nil}} = Test.drive(id, opts)
        expire(repo, id)
        id
      end

    assert_received {:lookup, ^key}
    refute_received {:lookup, ^key}
    [original, cached] = ids
    result = repo.get_by!(ActivityResult, idempotency_key: key)
    assert result.result == :erlang.term_to_binary(nil)
    assert result.run_id == original
    task = repo.get!(ActivityTask, result.task_id)
    assert task.run_id == original
    assert task.result == result.result
    assert repo.get_by!(ActivityTask, run_id: cached).result == result.result

    # Even apparent clock skew cannot turn a known originating task into
    # an ambiguous legacy result.
    repo.update_all(from(a in ActivityResult, where: a.run_id == ^original),
      set: [completed_at: DateTime.add(task.scheduled_at, -1, :microsecond)]
    )

    assert {:ok, plan} = Pruner.plan(repo: repo, idempotency_policy: :delete)

    assert {:ok, %{deleted_run_count: 2, deleted_idempotency_count: 1}} =
             Pruner.execute(plan, repo: repo)

    refute repo.get_by(ActivityResult, idempotency_key: key)
  end

  test "Observer null and empty signals are delivered as nil",
       %{repo: repo, opts: opts} do
    for form <- ["null", ""] do
      {:ok, id} = Continuum.start(Wait, :second, opts)
      :ok = Test.drive_until_state(id, [:suspended], opts)
      assert {:ok, nil} = Continuum.Observer.decode_signal_payload(form)
      assert :ok = Continuum.Observer.send_signal(id, "done", nil, opts)
      assert {:ok, %{result: nil}} = Test.drive(id, opts)
      assert repo.get_by!(Signal, run_id: id).payload == :erlang.term_to_binary(nil)
    end
  end

  test "a successor can await a child completed on either side of the handoff",
       %{repo: repo, opts: opts} do
    for order <- [:before, :after] do
      {:ok, parent} = Continuum.start(Handoff, :cancel, opts)
      :ok = Test.drive_until_state(parent, [:suspended], opts)
      child = repo.get_by!(Run, parent_run_id: parent).id
      :ok = Test.drive_until_state(child, [:suspended], opts)

      finish = fn ->
        :ok = Continuum.signal(child, :cancel_me, :done, opts)
        assert {:ok, %{result: :done}} = Test.drive(child, opts)
      end

      if order == :before, do: finish.()
      :ok = Continuum.signal(parent, :advance, true, opts)
      :ok = Test.drive_until_state(parent, [:completed], opts)
      next = successor(repo, parent)
      :ok = Test.drive_until_state(next, [:suspended], opts)
      if order == :after, do: finish.()

      assert repo.get!(Run, child).parent_run_id == next
      expire(repo, child)
      assert {:ok, plan} = Pruner.plan(repo: repo)
      refute child in plan.run_ids
      :ok = Continuum.signal(parent, :collect, true, opts)
      assert {:ok, %{run_id: ^next, result: :done}} = Test.drive(parent, opts)
      assert {:ok, plan} = Pruner.plan(repo: repo)
      assert child in plan.run_ids
      assert {:ok, _} = Pruner.execute(plan, repo: repo)
    end
  end

  test "a waiting parent receives the same result with and without pruning", ctx do
    for prune? <- [false, true] do
      {parent, child} = waiting_parent(ctx, {:next, :value})
      expire(ctx.repo, child)

      if prune? do
        assert {:ok, %{run_ids: []} = plan} = Pruner.plan(repo: ctx.repo)
        assert {:ok, %{deleted_run_count: 0}} = Pruner.execute(plan, repo: ctx.repo)
      end

      :ok = Continuum.signal(parent, :ready, :go, ctx.opts)
      assert {:ok, %{result: {:received, :value}}} = Test.drive(parent, ctx.opts)
      assert {:ok, %{run_count: 2} = plan} = Pruner.plan(repo: ctx.repo)
      assert child in plan.run_ids
      assert {:ok, %{deleted_run_count: 2}} = Pruner.execute(plan, repo: ctx.repo)
    end
  end

  test "the upgrade transfers legacy completed children before pruning and awaiting",
       %{repo: repo, opts: opts} = ctx do
    {parent, child} = waiting_parent(ctx, {:next, :value}, Handoff)
    :ok = Continuum.signal(parent, :advance, true, opts)
    :ok = Test.drive_until_state(parent, [:completed], opts)
    next = successor(repo, parent)
    :ok = Test.drive_until_state(next, [:suspended], opts)

    # Older versions left the completed child chain on its original parent.
    chain = from(r in Run, where: r.correlation_id == ^child)
    assert {2, _} = repo.update_all(chain, set: [parent_run_id: parent])
    repo.query!(Mix.Tasks.Continuum.Gen.Migration.child_handoffs_sql())
    assert [^next, ^next] = repo.all(from(r in chain, select: r.parent_run_id))

    expire(repo, child)
    assert {:ok, %{run_ids: []}} = Pruner.plan(repo: repo)
    :ok = Continuum.signal(parent, :collect, true, opts)
    assert {:ok, %{run_id: ^next, result: :value}} = Test.drive(parent, opts)
  end

  test "a parent reactivated after planning protects its child", %{repo: repo} = ctx do
    {parent, child} = waiting_parent(ctx, :value)
    expire(repo, child)
    parent_run = from(r in Run, where: r.id == ^parent)
    repo.update_all(parent_run, set: [state: "failed"])
    assert {:ok, %{run_ids: [^child]} = plan} = Pruner.plan(repo: repo)
    repo.update_all(parent_run, set: [state: "suspended"])
    assert {:error, :plan_changed} = Pruner.execute(plan, repo: repo)
    assert repo.get(Run, child)
  end

  test "a failed root can retry its activity and still await its continued child",
       %{repo: repo, opts: opts} = ctx do
    {parent, child, task, retry_opts} = failed_parent(ctx, {:next, :value})
    assert {:ok, %{status: :planned}} = ActivityOperations.retry(task.id, retry_opts)
    expire(repo, child)

    assert {:ok, %{run_ids: []}} = Pruner.plan(repo: repo)
    archive(repo)
    assert repo.get(Run, child)

    # A stale plan cannot defeat the same check at execution time.
    parent_run = from(r in Run, where: r.id == ^parent)
    repo.update_all(parent_run, set: [state: "cancelled"])
    assert {:ok, %{run_count: 2} = stale_plan} = Pruner.plan(repo: repo)
    repo.update_all(parent_run, set: [state: "failed"])
    assert {:error, :plan_changed} = Pruner.execute(stale_plan, repo: repo)

    Agent.update(Dependency, fn _ -> false end)

    assert {:ok, %{status: :executed}} =
             ActivityOperations.retry(task.id, [execute: true] ++ retry_opts)

    assert {:ok, %{result: {:received, :value}}} = Test.drive(parent, opts)
    assert {:ok, %{run_count: 2} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 2}} = Pruner.execute(plan, repo: repo)
  end

  test "expired failed parents and their children can be pruned without reopening a broken run",
       %{repo: repo, opts: opts} = ctx do
    {parent, child, task, retry_opts} = failed_parent(ctx, {:next, :value})
    tail = successor(repo, child)
    expire(repo, child)
    expire(repo, parent)
    archive(repo)
    refute repo.get(Run, child)
    assert repo.get(Run, tail)

    # A surviving continuation still supplies the result through its root ID.
    assert {:ok, %{status: :planned}} = ActivityOperations.retry(task.id, retry_opts)
    assert {:ok, %{run_ids: [^tail]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)

    assert {:error, :missing_child_history} = ActivityOperations.retry(task.id, retry_opts)

    # Bypass the preview to simulate a retry racing the cleanup transaction.
    instance = Instance.lookup(opts[:instance])
    policy = Continuum.Activity.Policy.normalize!(retry: [max_attempts: 1])
    events = repo.aggregate(Event, :count)

    assert {:error, :missing_child_history} =
             Postgres.retry_discarded_activity!(instance, task.id, policy, "test", "recovered")

    assert repo.aggregate(Event, :count) == events
    assert repo.aggregate(ActivityTask, :count) == 1
    refute repo.exists?(ActivityOperation)
    assert repo.get!(Run, parent).state == "failed"
    assert {:ok, %{run_ids: [^parent]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
  end

  test "a previously awaited child replays from the parent journal after pruning",
       %{repo: repo, opts: opts} = ctx do
    {parent, child, task, retry_opts} = failed_parent(ctx, :consumed)
    expire(repo, child)
    expire(repo, parent)
    assert {:ok, %{run_ids: [^child]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)

    Agent.update(Dependency, fn _ -> false end)
    assert {:ok, %{status: :planned}} = ActivityOperations.retry(task.id, retry_opts)

    assert {:ok, %{status: :executed}} =
             ActivityOperations.retry(task.id, [execute: true] ++ retry_opts)

    assert {:ok, %{result: {:received, :consumed}}} = Test.drive(parent, opts)
  end

  test "an inherited child reference blocks retry after the child and predecessor are gone",
       %{repo: repo, opts: opts} = ctx do
    {parent, child, task, retry_opts} = failed_handoff(ctx, :unconsumed)
    assert {:ok, %{status: :planned}} = ActivityOperations.retry(task.id, retry_opts)
    prune_child(repo, parent, child)

    assert {:error, :missing_child_history} = ActivityOperations.retry(task.id, retry_opts)
    instance = Instance.lookup(opts[:instance])
    policy = Continuum.Activity.Policy.normalize!(retry: [max_attempts: 1])

    assert {:error, :missing_child_history} =
             Postgres.retry_discarded_activity!(instance, task.id, policy, "test", "recovered")

    assert repo.get!(Run, parent).state == "failed"
    assert repo.aggregate(ActivityTask, :count) == 1
    refute repo.exists?(ActivityOperation)
  end

  test "a recorded outcome overrides an inherited child reference after pruning",
       %{repo: repo, opts: opts} = ctx do
    {parent, child, task, retry_opts} = failed_handoff(ctx, :consumed)
    compact_parent(ctx, task, :prefix)
    prune_child(repo, parent, child)
    Agent.update(Dependency, fn _ -> false end)

    assert {:ok, %{status: :executed}} =
             ActivityOperations.retry(task.id, [execute: true] ++ retry_opts)

    assert {:ok, %{result: :value}} = Test.drive(parent, opts)
  end

  test "a child start retained only in a snapshot protects both retry paths",
       %{repo: repo, opts: opts} = ctx do
    {parent, child, task, retry_opts} = failed_parent(ctx, :unconsumed)
    compact_parent(ctx, task, :prefix)
    assert {:ok, %{status: :planned}} = ActivityOperations.retry(task.id, retry_opts)
    prune_child(repo, parent, child)

    assert {:error, :missing_child_history} = ActivityOperations.retry(task.id, retry_opts)

    instance = Instance.lookup(opts[:instance])
    policy = Continuum.Activity.Policy.normalize!(retry: [max_attempts: 1])

    assert {:error, :missing_child_history} =
             Postgres.retry_discarded_activity!(instance, task.id, policy, "test", "recovered")

    assert repo.get!(Run, parent).state == "failed"
    assert repo.aggregate(ActivityTask, :count) == 1
    refute repo.exists?(ActivityOperation)
  end

  test "a missing raw prefix without a snapshot cannot be retried", %{repo: repo} = ctx do
    {parent, _child, task, opts} = failed_parent(ctx, :unconsumed)
    repo.delete_all(from(e in Event, where: e.run_id == ^parent and e.seq == 0))
    assert {:error, :incomplete_retry_history} = ActivityOperations.retry(task.id, opts)
  end

  test "a live await fails instead of suspending on a missing unobserved child",
       %{repo: repo, opts: opts} = ctx do
    {parent, child} = waiting_parent(ctx, :value)
    # Simulate a child deleted by an older release.
    repo.delete_all(from(r in Run, where: r.id == ^child))
    :ok = Continuum.signal(parent, :ready, :go, opts)

    assert {:error, %{state: :failed, error: %{reason: %{reason: :missing_child_history}}}} =
             Test.drive(parent, opts)
  end

  for {mode, input, event} <- [
        {:raw, :value, :child_completed},
        {:mixed, :fail, :child_failed},
        {:prefix, :cancel, :child_cancelled},
        {:full, :fail, :child_failed},
        {:legacy, {:error, :child_cancelled}, :child_completed}
      ] do
    test "a second await after pruning reuses the first outcome from #{mode} history",
         %{repo: repo, opts: opts} = ctx do
      {parent, child, task, retry_opts} =
        failed_parent(ctx, {:twice, unquote(Macro.escape(input))})

      compact_parent(ctx, task, unquote(mode))
      prune_child(repo, parent, child)
      Agent.update(Dependency, fn _ -> false end)

      assert {:ok, %{status: :executed}} =
               ActivityOperations.retry(task.id, [execute: true] ++ retry_opts)

      assert {:ok, %{result: {:twice, first, second}}} = Test.drive(parent, opts)
      assert first == second

      assert %{type: unquote(event), child_run_id: ^child} =
               Postgres.load(Instance.lookup(opts[:instance]), parent) |> List.last()
    end
  end

  test "archival keeps the path from a retained root through an expired middle to a live tail",
       %{repo: repo, opts: opts} do
    {:ok, root} = Continuum.start(Wait, :root, opts)
    :ok = Test.drive_until_state(root, [:completed], opts)
    middle = successor(repo, root)
    :ok = Test.drive_until_state(middle, [:completed], opts)
    tail = successor(repo, middle)
    :ok = Test.drive_until_state(tail, [:suspended], opts)
    expire(repo, root)
    repo.update_all(from(r in Run, where: r.id == ^root), set: [retention_until: nil])
    archive(repo)

    assert repo.get(Run, middle)
    assert {:error, :timeout} = Continuum.await(root, 0, opts)
    :ok = Continuum.signal(root, :done, :through_root, opts)
    assert {:ok, %{run_id: ^tail, result: :through_root}} = Test.drive(root, opts)

    # Archive the first cycle alone, then resume at the new oldest cycle.
    expire(repo, root)
    repo.update_all(from(r in Run, where: r.id == ^middle), set: [retention_until: nil])
    archive(repo)
    refute repo.get(Run, root)
    assert repo.get(Run, middle)
    expire(repo, root)
    archive(repo)
    refute repo.get(Run, middle)
    assert {:ok, %{run_id: ^tail, result: :through_root}} = Continuum.await(root, 0, opts)
  end

  test "archival keeps the delivery key through both handles and erases the payload",
       %{repo: repo, opts: opts} do
    {:ok, root} = Continuum.start(Wait, :first, opts)
    assert {:ok, :delivered} = Continuum.signal_unique(root, :next, :secret, "key", opts)
    :ok = Test.drive_until_state(root, [:completed], opts)
    tail = successor(repo, root)
    :ok = Test.drive_until_state(tail, [:suspended], opts)
    assert {:ok, :duplicate} = Continuum.signal_unique(root, :next, :retry, "key", opts)
    expire(repo, root)

    archive(repo)

    refute repo.get(Run, root)

    for id <- [root, tail] do
      assert {:ok, :duplicate} = Continuum.signal_unique(id, :next, :retry, "key", opts)
    end

    assert [%Signal{run_id: ^tail, delivered: true, payload: payload}] = repo.all(Signal)
    assert payload == :erlang.term_to_binary(nil)
    :ok = Continuum.signal(root, :done, :ok, opts)
    assert {:ok, %{run_id: ^tail, result: :ok}} = Test.drive(root, opts)
    expire(repo, root)
    assert {:ok, plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
    refute repo.exists?(Signal)
  end

  test "unique APIs reject missing and invalid keys before writing", %{repo: repo, opts: opts} do
    {:ok, id} = Continuum.start(Wait, :second, opts)
    assert {:error, :idempotency_key_required} = Continuum.start_unique(Echo, :ok, opts)

    for key <- [nil, "", 42, String.duplicate("x", 256), <<0>>, <<255>>] do
      assert {:error, _} = Continuum.start_unique(Echo, :ok, [idempotency_key: key] ++ opts)
      assert {:error, _} = Continuum.signal_unique(id, :noise, :payload, key, opts)
    end

    assert repo.aggregate(Run, :count) == 1
    refute repo.exists?(RunIngressKey)
    refute repo.exists?(Signal)
    :ok = Continuum.signal(id, :done, :ok, opts)
    assert {:ok, %{result: :ok}} = Test.drive(id, opts)
  end

  test "ordinary continued tuples cannot redirect await or signal delivery", %{opts: opts} do
    {:ok, other} = Continuum.start(Wait, :second, [namespace: "private"] ++ opts)
    result = {:continued, other}
    {:ok, id} = Continuum.start(Echo, result, opts)
    assert {:ok, %{run_id: ^id, result: ^result}} = Continuum.await(id, 1_000, opts)
    assert {:error, :run_terminal} = Continuum.signal(id, :done, :redirected, opts)
    :ok = Continuum.signal(other, :done, :original, opts)
    assert {:ok, %{result: :original}} = Test.drive(other, opts)
  end

  test "child waits preserve a continued tuple returned at the true chain tip", ctx do
    result = {:continued, Ecto.UUID.generate()}
    {parent, _child} = waiting_parent(ctx, {:next, result})
    :ok = Continuum.signal(parent, :ready, :go, ctx.opts)
    assert {:ok, %{result: {:received, ^result}}} = Test.drive(parent, ctx.opts)
  end

  defp successor(repo, id) do
    repo.one!(from(r in Run, where: r.continued_from_run_id == ^id, select: r.id))
  end

  defp start_failing_dependency do
    start_supervised!(%{
      id: Dependency,
      start: {Agent, :start_link, [fn -> true end, [name: Dependency]]}
    })
  end

  defp failed_parent(%{repo: repo, opts: opts} = ctx, value) do
    start_failing_dependency()
    {parent, child} = waiting_parent(ctx, value, RetryParent)
    :ok = Continuum.signal(parent, :ready, :go, opts)
    assert {:error, %{state: :failed}} = Test.drive(parent, opts)
    task = repo.one!(from(t in ActivityTask, where: t.run_id == ^parent))
    retry_opts = [operator: "test", reason: "dependency recovered"] ++ opts
    {parent, child, task, retry_opts}
  end

  defp failed_handoff(%{repo: repo, opts: opts} = ctx, mode) do
    start_failing_dependency()
    {root, child} = waiting_parent(ctx, mode, RetryHandoff)
    :ok = Continuum.signal(root, :ready, :go, opts)
    assert {:error, %{state: :failed}} = Test.drive(root, opts)
    parent = successor(repo, root)
    expire(repo, root)
    archive(repo)
    refute repo.get(Run, root)
    task = repo.get_by!(ActivityTask, run_id: parent)
    {parent, child, task, [operator: "test", reason: "dependency recovered"] ++ opts}
  end

  defp prune_child(repo, parent, child) do
    expire(repo, child)
    expire(repo, parent)
    assert {:ok, %{run_ids: [^child]} = plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
  end

  defp compact_parent(_ctx, _task, :raw), do: :ok

  defp compact_parent(%{repo: repo, opts: opts}, task, mode) do
    instance = Instance.lookup(opts[:instance])
    run = repo.get!(Run, task.run_id)
    events = Postgres.load(instance, run.id)

    prefix =
      case mode do
        :mixed -> Enum.take(events, 1)
        :full -> events
        _ -> Enum.take(events, task.seq)
      end

    assert {:ok, snapshot} = Snapshot.compact(run.id, run.version_hash, prefix)

    snapshot =
      if mode == :legacy do
        steps =
          Map.new(snapshot.steps_by_seq, fn {seq, step} ->
            {seq, Map.delete(step, "child_status")}
          end)

        %{snapshot | steps_by_seq: steps}
      else
        snapshot
      end

    :ok = Postgres.take_snapshot!(instance, snapshot)
    cut = min(task.seq, snapshot.through_seq + 1)
    repo.delete_all(from(e in Event, where: e.run_id == ^run.id and e.seq < ^cut))
  end

  defp archive(repo) do
    previous_shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)

    try do
      Mix.Task.rerun("continuum.archive_continued_chains", [
        "--repo",
        inspect(repo),
        "--older-than",
        "1d",
        "--execute"
      ])
    after
      Mix.shell(previous_shell)
    end
  end

  defp waiting_parent(%{repo: repo, opts: opts}, input, workflow \\ Parent) do
    {:ok, parent} = Continuum.start(workflow, input, opts)
    :ok = Test.drive_until_state(parent, [:suspended], opts)

    child =
      repo.one!(
        from(r in Run,
          where: r.parent_run_id == ^parent and is_nil(r.continued_from_run_id),
          select: r.id
        )
      )

    case input do
      {:twice, :fail} ->
        assert {:error, %{state: :failed}} = Test.drive(child, opts)

      {:twice, :cancel} ->
        :ok = Test.drive_until_state(child, [:suspended], opts)
        :ok = Continuum.cancel(child, opts)

      _ ->
        assert {:ok, %{state: :completed}} = Test.drive(child, opts)
    end

    {parent, child}
  end

  defp expire(repo, root) do
    past = DateTime.add(DateTime.utc_now(), -10, :day)

    repo.update_all(
      from(r in Run,
        where: r.correlation_id == ^root and r.state in ["completed", "failed", "cancelled"]
      ),
      set: [completed_at: past, retention_until: past]
    )
  end
end
