defmodule Continuum.ScheduleDispatchTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query

  alias Continuum.Runtime.{Instance, ScheduleRunner}
  alias Continuum.Schedules
  alias Continuum.Schema.{Run, RunIngressKey, Schedule}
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

    %{opts: start_runtime(__MODULE__, repo), due: DateTime.add(DateTime.utc_now(), -1, :second)}
  end

  defp start_runtime(name, repo) do
    children =
      Continuum.children(
        name: name,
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
      id: name,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
      type: :supervisor
    })

    instance = Instance.lookup(name)
    on_exit(fn -> Instance.register(%{instance | repo: nil}) end)
    [instance: instance]
  end

  test "a drained runner leaves due schedules and recurring cursors untouched", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)

    {:ok, recurring} =
      Continuum.schedule_every(
        Flow,
        :repeat,
        60_000,
        [starts_at: due, missed: :catch_up, overlap: :allow] ++ opts
      )

    original = repo.get!(Schedule, id)
    {:ok, definition} = Schedules.get_recurring(recurring, opts)
    assert {:ok, _} = Continuum.drain(opts)
    assert {:ok, 0} = ScheduleRunner.dispatch_once(opts)
    assert repo.get!(Schedule, id) == original
    assert {:ok, ^definition} = Schedules.get_recurring(recurring, opts)
    assert repo.aggregate(Schedule, :count) == 1
    refute repo.exists?(Run)
  end

  test "draining after a claim hands its final attempt to a ready runner without backoff", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    query = from(s in Schedule, where: s.id == ^id)
    repo.update_all(query, set: [attempt: 11, last_error: "prior failure"])
    original = repo.get!(Schedule, id)
    delayed = stall_claim(id, 12, opts)
    assert {:ok, _} = Continuum.drain(opts)
    resume_claim(delayed, id)

    assert repo.get!(Schedule, id) == original
    refute_received {:schedule, ^id, _, 12}
    peer = start_runtime(__MODULE__.Peer, repo)
    assert {:ok, 1} = ScheduleRunner.dispatch_once(peer)
    assert {:ok, %{state: :started, attempt: 12, last_error: nil}} = Schedules.get(id, opts)
    assert {:ok, %{result: :work}} = Continuum.await(original.run_id, 5_000, peer)
  end

  test "a draining stale runner cannot give back a reclaimed attempt", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    delayed = stall_claim(id, 1, opts)
    query = from(s in Schedule, where: s.id == ^id)
    repo.update_all(query, set: [claimed_at: DateTime.add(due, -60, :second)])
    peer = start_runtime(__MODULE__.Peer, repo)
    current = stall_claim(id, 2, peer)
    assert {:ok, _} = Continuum.drain(opts)
    resume_claim(delayed, id)
    assert {:ok, %{state: :starting, attempt: 2, run_id: run_id}} = Schedules.get(id, opts)
    resume_claim(current, id)
    assert {:ok, %{result: :work}} = Continuum.await(run_id, 5_000, peer)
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

  test "a cancelled retry fences a delayed runner before it can create the run", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    delayed = stall_claim(id, 1, opts)
    original = repo.get!(Schedule, id)
    query = from(s in Schedule, where: s.id == ^id)

    # A second runner reclaims the stale attempt on a node lacking this
    # version. The first runner still holds the original, resolvable claim.
    repo.update_all(query,
      set: [
        claimed_at: DateTime.add(due, -60, :second),
        version_hash: :crypto.strong_rand_bytes(32)
      ]
    )

    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert_receive {:schedule, ^id, :retried, 2}
    repo.update_all(query, set: [version_hash: original.version_hash])
    assert :ok = Schedules.cancel(id, opts)

    resume_claim(delayed, id)
    assert {:ok, %{state: :cancelled, attempt: 2}} = Schedules.get(id, opts)
    refute repo.get(Run, original.run_id)
    refute repo.exists?(from(k in RunIngressKey, where: k.run_id == ^original.run_id))
    refute_received {:schedule, ^id, _, 1}
  end

  test "a stale owner cannot start, retry or fail a newer starting attempt", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    for {attempt, outcome} <- [{1, :start}, {1, :retry}, {12, :fail}] do
      {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
      query = from(s in Schedule, where: s.id == ^id)
      repo.update_all(query, set: [attempt: attempt - 1])
      if outcome != :start, do: repo.update_all(query, set: [input: <<"broken">>])

      delayed = stall_claim(id, attempt, opts)
      repo.update_all(query, inc: [attempt: 1])
      current = repo.get!(Schedule, id)
      assert current.state == "starting"
      resume_claim(delayed, id)

      assert repo.get!(Schedule, id) == current
      refute repo.get(Run, current.run_id)
      refute repo.exists?(from(k in RunIngressKey, where: k.run_id == ^current.run_id))
      refute_received {:schedule, ^id, _, ^attempt}
    end
  end

  test "a stale registry entry retries and eventually fails while the claim is still owned", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)

    # A hot upgrade can leave an older hash pointing at a reloaded module.
    old_hash = :crypto.hash(:sha256, "previous schedule dispatch workflow")
    :ok = Continuum.VersionRegistry.register(Flow, 1, old_hash, Flow)
    query = from(s in Schedule, where: s.id == ^id)
    repo.update_all(query, set: [version_hash: old_hash])

    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)

    assert {:ok, %{state: :scheduled, attempt: 1, last_error: error, run_id: run_id}} =
             Schedules.get(id, opts)

    assert error =~ "stale_schedule_claim"
    repo.update_all(query, set: [attempt: 11, scheduled_at: due])
    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert {:ok, %{state: :failed, attempt: 12}} = Schedules.get(id, opts)
    refute repo.get(Run, run_id)
    refute repo.exists?(from(k in RunIngressKey, where: k.run_id == ^run_id))
  end

  test "the schedule is started when the initial run lease commits", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    {:ok, %{run_id: run_id}} = Schedules.get(id, opts)
    handler = make_ref()
    test = self()

    :telemetry.attach(
      handler,
      [:continuum, :lease, :acquired],
      fn _, _, metadata, _ ->
        if metadata.run_id == run_id do
          send(test, {:at_commit, repo.get!(Schedule, id).state})
        end
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert_receive {:at_commit, "started"}
    assert {:ok, %{result: :work}} = Continuum.await(run_id, 5_000, opts)
  end

  defp stall_claim(id, attempt, opts) do
    test = self()
    handler = make_ref()
    instance = opts[:instance].name

    events =
      for event <- [:claimed, :started, :retried, :failed], do: [:continuum, :schedule, event]

    :telemetry.attach_many(
      handler,
      events,
      fn
        [:continuum, :schedule, :claimed],
        _,
        %{instance: ^instance, schedule_id: ^id, attempt: ^attempt},
        _ ->
          send(test, {:claimed, id})

          receive do
            {:resume, ^id} -> :ok
          after
            10_000 -> :ok
          end

        [:continuum, :schedule, event], _, %{schedule_id: ^id, attempt: number}, _ ->
          send(test, {:schedule, id, event, number})

        _, _, _, _ ->
          :ok
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
    task = Task.async(fn -> ScheduleRunner.dispatch_once(opts) end)
    assert_receive {:claimed, ^id}, 5_000
    task
  end

  defp resume_claim(task, id) do
    send(task.pid, {:resume, id})
    assert {:ok, 1} = Task.await(task, 5_000)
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
