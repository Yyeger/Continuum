defmodule Continuum.Runtime.DescendantIdTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query
  alias Continuum.{Pruner, Test}
  alias Continuum.Runtime.Instance
  alias Continuum.Schema.{ActivityResult, Run}

  defmodule Store do
    use Continuum.Activity
    def run(value), do: {:ok, value}
  end

  defmodule Child do
    use Continuum.Workflow
    def run(:probe), do: {:ok, :probe}
    def run(key), do: activity(Store.run(key), idempotency_key: "child-" <> key)
  end

  defmodule Parent do
    use Continuum.Workflow

    def run({:start, key}) do
      child = start_child(Child, key, id: "fixed")
      {:ok, ^key} = await_child(child)
      continue_as_new({:finish, key, child.child_run_id})
    end

    def run({:finish, :probe, child}), do: {:probe, child}

    def run({:finish, key, child}) do
      {:ok, ^key} = activity(Store.run(key), idempotency_key: "tail-" <> key)
      {key, child}
    end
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
    %{instance: instance, root: Ecto.UUID.generate()}
  end

  test "reusing a pruned root skips all retained child and continuation IDs",
       %{repo: repo} = ctx do
    ids =
      for key <- ["first", "second", "third"] do
        {child, tail} = run_family(ctx, key)
        prune_family(ctx, child, tail)
        [child, tail]
      end
      |> List.flatten()

    assert Enum.uniq(ids) == ids
    assert Enum.sort(ids) == Enum.sort(repo.all(from(a in ActivityResult, select: a.run_id)))
  end

  test "derived IDs cannot replace unrelated explicit starts",
       %{repo: repo, instance: instance} = ctx do
    {child, tail} = run_family(ctx, :probe)
    prune_family(ctx, child, tail)

    for id <- [child, tail] do
      assert {:ok, ^id} =
               Continuum.start(Child, :probe, instance: instance, run_id: id, namespace: "other")

      assert {:ok, %{result: {:ok, :probe}}} = Test.drive(id, instance: instance)
    end

    {new_child, new_tail} = run_family(ctx, "replacement")
    assert new_child != child
    assert new_tail != tail
    assert repo.get!(Run, child).namespace == "other"
    assert repo.get!(Run, tail).namespace == "other"
  end

  defp run_family(%{instance: instance, root: id}, key) do
    input = {:start, key}
    assert {:ok, ^id} = Continuum.start(Parent, input, instance: instance, run_id: id)
    assert {:ok, %{run_id: tail, result: {^key, child}}} = Test.drive(id, instance: instance)
    history = Instance.journal(instance).load(instance, id)

    assert [
             %{type: :child_started, child_run_id: ^child},
             %{type: :child_completed, child_run_id: ^child},
             %{type: :run_continued_as_new, next_run_id: ^tail}
           ] = history

    assert {:continued, ^tail} = Test.replay(Parent, input, history, run_id: id)
    {child, tail}
  end

  defp prune_family(%{repo: repo, root: root}, child, tail) do
    past = DateTime.add(DateTime.utc_now(), -1, :day)
    ids = [root, child, tail]

    repo.update_all(from(r in Run, where: r.id in ^ids),
      set: [completed_at: past, retention_until: past]
    )

    for count <- [1, 2] do
      assert {:ok, %{run_count: ^count} = plan} = Pruner.plan(repo: repo)
      assert {:ok, %{deleted_run_count: ^count}} = Pruner.execute(plan, repo: repo)
    end
  end
end
