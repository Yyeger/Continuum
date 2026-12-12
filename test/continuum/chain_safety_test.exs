defmodule Continuum.ChainSafetyTest do
  use ExUnit.Case,
    async: false,
    parameterize: [
      %{repo: Continuum.Test.Repo},
      %{repo: Continuum.Test.SQLiteRepo, sqlite: true}
    ]

  import Ecto.Query

  alias Continuum.{Pruner, Test}
  alias Continuum.Runtime.Instance
  alias Continuum.Schema.{Run, RunIngressKey, Signal}

  defmodule Echo do
    use Continuum.Workflow, version: 1

    def run({:next, value}), do: continue_as_new(value)
    def run(value), do: value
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

    def run(:first) do
      await(signal(:next))
      continue_as_new(:second)
    end

    def run(:second), do: await(signal(:done))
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

  test "archival keeps the delivery key through both handles and erases the payload",
       %{repo: repo, opts: opts} do
    {:ok, root} = Continuum.start(Wait, :first, opts)
    assert {:ok, :delivered} = Continuum.signal_unique(root, :next, :secret, "key", opts)
    :ok = Test.drive_until_state(root, [:completed], opts)
    tail = repo.one!(from(r in Run, where: r.continued_from_run_id == ^root, select: r.id))
    :ok = Test.drive_until_state(tail, [:suspended], opts)
    assert {:ok, :duplicate} = Continuum.signal_unique(root, :next, :retry, "key", opts)
    expire(repo, root)

    previous_shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)
    on_exit(fn -> Mix.shell(previous_shell) end)

    Mix.Task.rerun("continuum.archive_continued_chains", [
      "--repo",
      inspect(repo),
      "--older-than",
      "1d",
      "--execute"
    ])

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

  defp waiting_parent(%{repo: repo, opts: opts}, input) do
    {:ok, parent} = Continuum.start(Parent, input, opts)
    :ok = Test.drive_until_state(parent, [:suspended], opts)

    child =
      repo.one!(
        from(r in Run,
          where: r.parent_run_id == ^parent and is_nil(r.continued_from_run_id),
          select: r.id
        )
      )

    assert {:ok, %{state: :completed}} = Test.drive(child, opts)
    {parent, child}
  end

  defp expire(repo, root) do
    past = DateTime.add(DateTime.utc_now(), -10, :day)

    repo.update_all(
      from(r in Run, where: r.correlation_id == ^root and r.state == "completed"),
      set: [completed_at: past, retention_until: past]
    )
  end
end
