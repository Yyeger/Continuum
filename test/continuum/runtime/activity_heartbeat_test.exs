defmodule Continuum.Runtime.ActivityHeartbeatTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query

  alias Continuum.Activity.Context
  alias Continuum.ActivityOperations
  alias Continuum.Runtime.{ActivityWorker, ActivityWorker.Dispatcher, Instance, JournalError}
  alias Continuum.Schema.{ActivityResult, ActivityTask}
  alias Continuum.Test
  alias Continuum.Test.ImpureProbe

  defmodule Upload do
    use Continuum.Activity,
      context: true,
      timeout: {:seconds, 5},
      heartbeat_timeout: 250,
      retry: [max_attempts: 2, base_ms: 0]

    def run(%{attempt: 1} = context, {:stall, probe}) do
      Process.flag(:trap_exit, true)
      :ok = Context.heartbeat(context, :started)
      ImpureProbe.notify_and_block(probe, :started, {:ok, :late})
    end

    def run(%{attempt: 2}, {:stall, _probe}), do: {:ok, :recovered}

    def run(context, :progress) do
      for i <- 1..8 do
        Process.sleep(50)
        :ok = Context.heartbeat(context, %{chunk: i})
      end

      {:ok, :finished}
    end

    def run(_context, :silent) do
      Process.sleep(350)
      {:ok, :finished}
    end
  end

  defmodule Flow do
    use Continuum.Workflow, version: 1

    def run({:stall, probe} = input), do: activity(Upload.run(input), idempotency_key: probe)

    def run(:silent), do: activity(Upload.run(:silent), heartbeat_timeout: nil)

    def run(:deadline) do
      activity(Upload.run(:progress),
        timeout: 350,
        heartbeat_timeout: 220,
        retry: [max_attempts: 1]
      )
    end

    def run(:fail) do
      {:ok, value} =
        activity(Upload.run(:silent), heartbeat_timeout: 150, retry: [max_attempts: 1])

      value
    end

    def run(:invalid), do: activity(Upload.run(:silent), heartbeat_timeout: 0)
    def run(:batch), do: activity_all([Upload.run(:progress), Upload.run(:progress)])
  end

  setup %{repo: repo} do
    if repo == Continuum.Test.Repo do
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
    %{opts: [instance: instance], instance: instance}
  end

  test "automatic lease renewals cannot keep a stalled attempt alive", ctx do
    previous = Application.get_env(:continuum, :task_lease_renew_ms)
    Application.put_env(:continuum, :task_lease_renew_ms, 30)

    on_exit(fn ->
      if previous,
        do: Application.put_env(:continuum, :task_lease_renew_ms, previous),
        else: Application.delete_env(:continuum, :task_lease_renew_ms)
    end)

    {run, task} = start_stalled(ctx)
    worker = Task.async(fn -> ActivityWorker.execute(task) end)
    assert_receive {:started, body}, 1_000
    ref = Process.monitor(body)
    assert_receive {:DOWN, ^ref, :process, ^body, :killed}, 2_000
    assert :ok = Task.await(worker)
    assert {:ok, %{result: {:ok, :recovered}}} = Test.drive(run, ctx.opts)

    assert {:ok, %{attempts: [first, second]}} = ActivityOperations.get(task.id, ctx.opts)
    assert %{outcome: :retrying, error: :heartbeat_timeout} = first
    assert %{outcome: :completed, attempt: 2} = second
    {Upload, :run, [input]} = task.mfa
    replay_opts = [journal: Instance.journal(ctx.instance)] ++ ctx.opts
    assert :ok = Test.Paranoid.verify_run!(Flow, input, run, replay_opts)
  end

  test "a queued late reply cannot win and the old attempt cannot commit after reclaim",
       %{instance: instance, repo: repo} = ctx do
    {run, task} = start_stalled(ctx)
    worker = Task.async(fn -> ActivityWorker.execute(task) end)
    assert_receive {:started, body}, 1_000
    ref = Process.monitor(body)
    :erlang.suspend_process(worker.pid)

    try do
      Process.sleep(task.heartbeat_timeout_ms + 25)
      send(body, :continue)
      assert_receive {:DOWN, ^ref, :process, ^body, :normal}, 1_000
    after
      :erlang.resume_process(worker.pid)
    end

    assert :ok = Task.await(worker)
    assert {:ok, replacement} = Dispatcher.claim_one(instance, task.id, 2, task.lease_owner)
    assert {:error, :lease_lost} = Context.heartbeat(Context.from_task(task), :late)

    journal = Instance.journal(instance)

    assert_raise JournalError, fn ->
      journal.complete_activity_task!(instance, task, :late, task.run_lease_token)
    end

    refute repo.exists?(from(r in ActivityResult, where: r.run_id == ^run))
    assert [%{type: :activity_scheduled}] = journal.load(instance, run)
    assert :ok = ActivityWorker.execute(replacement)
    assert {:ok, %{result: {:ok, :recovered}}} = Test.drive(run, ctx.opts)

    assert [
             %{type: :activity_scheduled},
             %{type: :activity_completed, payload: {:ok, :recovered}}
           ] =
             journal.load(instance, run)
  end

  test "persisted progress resets the deadline independently for batch members", ctx do
    {:ok, run} = Continuum.start(Flow, :batch, ctx.opts)
    assert {:ok, %{result: [ok: :finished, ok: :finished]}} = Test.drive(run, ctx.opts)

    assert [a, b] = ctx.repo.all(from(t in ActivityTask, where: t.run_id == ^run))

    for task <- [a, b] do
      assert task.attempt == 1
      assert :erlang.binary_to_term(task.mfa).heartbeat_timeout_ms == 250
      assert :erlang.binary_to_term(task.heartbeat_details) == %{chunk: 8}
    end
  end

  test "the overall timeout still applies and a call can disable progress checks", ctx do
    {:ok, run} = Continuum.start(Flow, :deadline, ctx.opts)
    assert {:ok, %{result: {:error, :timeout}}} = Test.drive(run, ctx.opts)

    {:ok, silent} = Continuum.start(Flow, :silent, ctx.opts)
    assert {:ok, %{result: {:ok, :finished}}} = Test.drive(silent, ctx.opts)
  end

  test "a missing initial heartbeat fails and the manual retry preserves the deadline", ctx do
    {:ok, run} = Continuum.start(Flow, :fail, ctx.opts)
    assert {:error, %{state: :failed}} = Test.drive(run, ctx.opts)
    task = ctx.repo.one!(from(t in ActivityTask, where: t.run_id == ^run))
    assert :erlang.binary_to_term(task.error) == :heartbeat_timeout
    retry_opts = [operator: "test", reason: "recovered"] ++ ctx.opts

    assert {:ok, %{retry_policy: %{heartbeat_timeout_ms: 150}}} =
             ActivityOperations.retry(task.id, retry_opts)

    assert {:ok, %{successor_task_id: successor}} =
             ActivityOperations.retry(task.id, [execute: true] ++ retry_opts)

    assert :erlang.binary_to_term(ctx.repo.get!(ActivityTask, successor).mfa).heartbeat_timeout_ms ==
             150
  end

  test "an invalid call-site heartbeat budget fails before scheduling", ctx do
    {:ok, run} = Continuum.start(Flow, :invalid, ctx.opts)

    assert {:error, %{state: :failed, error: %{reason: %ArgumentError{}}}} =
             Test.drive(run, ctx.opts)

    refute ctx.repo.exists?(from(t in ActivityTask, where: t.run_id == ^run))
  end

  defp start_stalled(ctx) do
    probe = ImpureProbe.register()
    {:ok, run} = Continuum.start(Flow, {:stall, probe}, ctx.opts)

    claimed =
      Enum.find_value(1..200, fn _ ->
        with %ActivityTask{id: id} <-
               ctx.repo.one(from(t in ActivityTask, where: t.run_id == ^run)),
             {:ok, task} <- Dispatcher.claim_one(ctx.instance, id, 1, "upload") do
          task
        else
          _ -> Process.sleep(5) && nil
        end
      end)

    assert %{heartbeat_timeout_ms: 250} = claimed
    {run, claimed}
  end
end
