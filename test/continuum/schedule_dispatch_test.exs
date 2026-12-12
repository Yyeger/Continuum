defmodule Continuum.ScheduleDispatchTest do
  use ExUnit.Case,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  import Ecto.Query

  alias Continuum.{Pruner, RecurringSchedules, Schedules, Test}
  alias Continuum.Runtime.{Instance, ScheduleRunner, SQL}
  alias Continuum.Schema.{Event, RecurringSchedule, Run, RunIngressKey, Schedule}
  alias Continuum.Test.{Repo, SQLiteCase, SQLiteRepo}

  defmodule Flow do
    use Continuum.Workflow
    def run(input), do: input
  end

  defmodule ContinuingFlow do
    use Continuum.Workflow
    def run(:done), do: :done
    def run(:first), do: continue_as_new(:wait)
    def run(:wait), do: await(signal(:done))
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

  test "Multi and direct starts use the same row for a raw UUID", %{repo: repo, opts: opts} do
    raw = Ecto.UUID.bingenerate()
    id = Ecto.UUID.load!(raw)
    tx_opts = if repo == SQLiteRepo, do: [mode: :immediate], else: []

    multi =
      Continuum.Multi.enqueue(Ecto.Multi.new(), :job, Flow, :first, [run_id: raw] ++ opts)

    assert {:ok, %{job: %{run_id: ^id, status: :enqueued}}} = repo.transaction(multi, tx_opts)
    assert {:error, _} = Continuum.start(Flow, :second, [run_id: raw] ++ opts)
    assert repo.aggregate(Run, :count) == 1
    assert %{correlation_id: ^id} = repo.get!(Run, id)
    assert {:ok, %{result: :first}} = Test.drive(id, opts)
  end

  test "the schedule claim and run use canonical UUIDs and preserve SQLite text case", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    raw = Ecto.UUID.bingenerate()
    upper = String.upcase(Ecto.UUID.generate())
    stored = if repo == SQLiteRepo, do: upper, else: String.downcase(upper)

    for {supplied, expected} <- [{raw, Ecto.UUID.load!(raw)}, {upper, stored}] do
      settings = [id: supplied, run_id: supplied] ++ opts
      assert {:ok, ^expected} = Continuum.schedule_at(Flow, :work, due, settings)
      assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)

      assert {:ok, %{id: ^expected, run_id: ^expected, state: :started}} =
               Schedules.get(supplied, opts)

      assert {:ok, %{result: :work}} = Continuum.await(expected, 5_000, opts)
    end
  end

  test "an unreadable recurring input does not prevent inspection of the definition or its peers",
       %{repo: repo, opts: opts} do
    opts = [overlap: :allow, missed: :skip] ++ opts
    raw = Ecto.UUID.bingenerate()
    id = Ecto.UUID.load!(raw)
    {:ok, ^id} = Continuum.schedule_cron(Flow, :old, "0 9 * * *", [id: raw] ++ opts)
    {:ok, good} = Continuum.schedule_every(Flow, :healthy, 60_000, opts)
    atom = "retired_input_" <> Ecto.UUID.generate()
    bytes = <<131, 119, byte_size(atom), atom::binary>>
    repo.update_all(from(r in RecurringSchedule, where: r.id == ^id), set: [input: bytes])

    assert {:ok, %{id: ^id, input: nil, input_error: :undecodable} = row} =
             Schedules.get_recurring(raw, opts)

    assert {:ok, %{entries: entries}} = Schedules.list_recurring(opts)
    assert row in entries
    assert %{input: :healthy} = Enum.find(entries, &(&1.id == good))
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
    drain = begin_drain(opts)
    resume_claim(delayed, id)

    assert {:ok, %{abandoned_claim_count: 0}} = Task.await(drain)
    assert Continuum.drained?(opts)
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
    drain = begin_drain(opts)
    resume_claim(delayed, id)
    assert {:ok, %{abandoned_claim_count: 0}} = Task.await(drain)
    assert {:ok, %{state: :starting, attempt: 2, run_id: run_id}} = Schedules.get(id, opts)
    resume_claim(current, id)
    assert {:ok, %{result: :work}} = Continuum.await(run_id, 5_000, peer)
  end

  test "drain waits until every unstarted occurrence in a batch has been returned", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    ids =
      for i <- 1..3 do
        {:ok, id} = Continuum.schedule_at(Flow, i, due, opts)
        id
      end

    # A draining node must hand off the remaining batch before decoding it,
    # even if the local node cannot decode the input on the final attempt.
    query = from(s in Schedule, where: s.id in ^ids, order_by: s.id)
    repo.update_all(exclude(query, :order_by), set: [attempt: 11, input: <<"broken">>])
    original = repo.all(query)
    owner = self()
    handler = make_ref()

    :telemetry.attach(
      handler,
      [:continuum, :schedule, :claimed],
      fn _, _, _, _ ->
        :telemetry.detach(handler)
        send(owner, :batch_claimed)

        receive do
          :resume -> :ok
        after
          10_000 -> :ok
        end
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
    runner = Task.async(fn -> ScheduleRunner.dispatch_once(opts) end)
    assert_receive :batch_claimed, 5_000
    assert Enum.all?(repo.all(query), &(&1.state == "starting"))
    drain = begin_drain(opts)
    send(runner.pid, :resume)
    assert {:ok, %{abandoned_claim_count: 0}} = Task.await(drain)
    assert repo.all(query) == original
    assert {:ok, 3} = Task.await(runner)
  end

  test "a stalled schedule batch past the deadline makes drain degraded", %{
    repo: repo,
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    original = repo.get!(Schedule, id)
    delayed = stall_claim(id, 1, opts)
    assert {:ok, %{abandoned_claim_count: 1}} = Continuum.drain([timeout: 30] ++ opts)
    assert %{state: :degraded, drained?: false} = Continuum.readiness(opts)
    resume_claim(delayed, id)
    assert repo.get!(Schedule, id) == original
  end

  test "a runner lost during handoff reports an abandoned batch without leaking a reservation", %{
    opts: opts,
    due: due
  } do
    {:ok, id} = Continuum.schedule_at(Flow, :work, due, opts)
    delayed = stall_claim(id, 1, opts)
    drain = begin_drain(opts)
    Task.shutdown(delayed, :brutal_kill)
    assert {:ok, %{abandoned_claim_count: 1}} = Task.await(drain, 1_000)
    assert %{state: :degraded, pending_claim_count: 0} = Continuum.readiness(opts)
  end

  defp begin_drain(opts) do
    assert %{pending_claim_count: 1} = Continuum.readiness(opts)
    drain = Task.async(fn -> Continuum.drain(opts) end)

    assert Enum.any?(1..100, fn _ ->
             Process.sleep(5)
             Continuum.readiness(opts).state == :draining
           end)

    assert is_nil(Task.yield(drain, 0))
    drain
  end

  test "a run ID collision in another namespace cannot block subsequent occurrences", ctx do
    %{repo: repo, opts: opts} = ctx
    slot = first_occurrence(ctx, :done)
    instance = opts[:instance]
    journal = Instance.journal(instance)

    :ok =
      journal.start_run(instance, slot.run_id, ContinuingFlow, :wait,
        namespace: "unrelated",
        idempotency_key: "schedule:#{slot.id}"
      )

    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert repo.get!(Schedule, slot.id).state == "failed"
    assert_overlap(ctx, slot, :scheduled)
  end

  test "an unrelated continuation reusing a pruned occurrence ID does not count as overlap",
       ctx do
    %{repo: repo, opts: opts, due: due} = ctx
    slot = first_occurrence(ctx, :done)
    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    :ok = Test.drive_until_state(slot.run_id, [:completed], opts)

    repo.update_all(from(r in Run, where: r.id == ^slot.run_id), set: [retention_until: due])
    assert {:ok, plan} = Pruner.plan(repo: repo, idempotency_policy: :delete)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)

    instance = opts[:instance]
    journal = Instance.journal(instance)

    :ok =
      journal.start_run(instance, slot.run_id, ContinuingFlow, :first,
        namespace: slot.namespace,
        idempotency_key: "unrelated"
      )

    :ok = Test.drive_until_state(slot.run_id, [:completed], opts)
    assert repo.exists?(from(r in Run, where: r.continued_from_run_id == ^slot.run_id))
    assert_overlap(ctx, slot, :scheduled)
  end

  test "a reclaimed occurrence protects a live continuation after archival and code removal",
       ctx do
    %{repo: repo, opts: opts, due: due} = ctx
    slot = first_occurrence(ctx, :first)
    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    :ok = Test.drive_until_state(slot.run_id, [:completed], opts)
    assert RecurringSchedules.outstanding?(repo, slot.recurring_schedule_id)

    # Archival removes the completed prefix and preserves the ingress key.
    repo.delete_all(from(e in Event, where: e.run_id == ^slot.run_id))
    repo.delete_all(from(r in Run, where: r.id == ^slot.run_id))
    assert RecurringSchedules.outstanding?(repo, slot.recurring_schedule_id)

    # A legacy runner committed the run but never marked the schedule started.
    # This node no longer has the workflow version pinned by that occurrence.
    repo.update_all(from(s in Schedule, where: s.id == ^slot.id),
      set: [
        state: "starting",
        started_at: nil,
        claimed_at: DateTime.add(due, -60),
        attempt: 11,
        version_hash: :crypto.strong_rand_bytes(32)
      ]
    )

    assert {:ok, 1} = ScheduleRunner.dispatch_once(opts)
    assert %{state: "started", attempt: 12, last_error: nil} = repo.get!(Schedule, slot.id)
    refute repo.get(Run, slot.run_id)
    assert_overlap(ctx, slot, :skipped)
  end

  defp first_occurrence(%{opts: opts, repo: repo, due: due}, input) do
    settings = [
      starts_at: DateTime.add(due, -60),
      namespace: "billing",
      missed: :catch_up,
      overlap: :skip
    ]

    {:ok, id} = Continuum.schedule_every(ContinuingFlow, input, 60_000, settings ++ opts)
    assert {:ok, 1} = RecurringSchedules.materialize(opts[:instance], 1)
    :ok = Schedules.pause_recurring(id, opts)
    repo.one!(from(s in Schedule, where: s.recurring_schedule_id == ^id))
  end

  defp assert_overlap(%{opts: opts, repo: repo, due: due}, slot, status) do
    id = slot.recurring_schedule_id
    historical = DateTime.add(slot.occurrence_at, -60)

    assert {:ok, %{entries: [%{status: ^status}]}} =
             Schedules.backfill(id, historical, historical, opts)

    :ok = Schedules.resume_recurring(id, opts)
    assert {:ok, 1} = RecurringSchedules.materialize(opts[:instance], 1)

    next =
      repo.one!(
        from(s in Schedule, where: s.recurring_schedule_id == ^id and s.occurrence_at == ^due)
      )

    assert next.state == Atom.to_string(status)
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

  test "draining a stale claim recovers a legacy committed start without reopening cancellation",
       ctx do
    {id, run_id} = legacy_start(ctx, "billing")
    # INTEGER_EXT is another valid encoding of the same small integer.
    ctx.repo.update_all(from(r in Run, where: r.id == ^run_id), set: [input: <<131, 98, 7::32>>])
    drain_reclaim(ctx, id)
    assert ctx.repo.get!(Run, run_id).state == "running"
    assert {:ok, %{state: :started, attempt: 11, last_error: nil}} = Schedules.get(id, ctx.opts)
    assert {:error, :already_started} = Schedules.cancel(id, ctx.opts)
  end

  test "a retained key cannot hide a surviving run's different version during drain", ctx do
    assert_mismatched_start(ctx, version_hash: :crypto.strong_rand_bytes(32))
  end

  test "a retained key cannot hide a surviving run's different input during drain", ctx do
    assert_mismatched_start(ctx, input: :erlang.term_to_binary(7.0))
  end

  defp assert_mismatched_start(%{repo: repo, opts: opts} = ctx, changes) do
    {id, run_id} = legacy_start(ctx, "billing")
    repo.update_all(from(r in Run, where: r.id == ^run_id), set: changes)
    assert repo.exists?(from(k in RunIngressKey, where: k.run_id == ^run_id))
    drain_reclaim(ctx, id)

    assert {:ok, %{state: :scheduled, attempt: 11}} = Schedules.get(id, opts)
    peer = start_runtime(__MODULE__.Peer, repo)
    assert {:ok, 1} = ScheduleRunner.dispatch_once(peer)
    assert {:ok, %{state: :failed, last_error: error}} = Schedules.get(id, peer)
    assert error =~ "run_id_collision"
    assert repo.get!(Run, run_id).state == "running"
  end

  test "drain recovers a pruned start from its ingress key without decoding the input", ctx do
    id = pruned_start(ctx)
    drain_reclaim(ctx, id)
    assert %{state: "started", attempt: 11, last_error: nil} = ctx.repo.get!(Schedule, id)
    assert {:error, :already_started} = Schedules.cancel(id, ctx.opts)
  end

  test "dispatch recovers a pruned start before decoding the input", ctx do
    id = pruned_start(ctx)
    assert {:ok, 1} = ScheduleRunner.dispatch_once(ctx.opts)
    assert %{state: "started", attempt: 12, last_error: nil} = ctx.repo.get!(Schedule, id)
    assert {:error, :already_started} = Schedules.cancel(id, ctx.opts)
  end

  defp pruned_start(ctx) do
    %{repo: repo, due: due} = ctx
    {id, run_id} = legacy_start(ctx, "billing")

    repo.update_all(from(r in Run, where: r.id == ^run_id),
      set: [state: "completed", completed_at: due, retention_until: due]
    )

    assert {:ok, plan} = Pruner.plan(repo: repo)
    assert {:ok, %{deleted_run_count: 1}} = Pruner.execute(plan, repo: repo)
    repo.update_all(from(s in Schedule, where: s.id == ^id), set: [input: <<"broken">>])
    refute repo.get(Run, run_id)
    id
  end

  test "drain ignores an identical run ID and ingress key in another namespace", ctx do
    {id, _run_id} = legacy_start(ctx, "unrelated")
    drain_reclaim(ctx, id)
    assert {:ok, %{state: :scheduled, attempt: 11}} = Schedules.get(id, ctx.opts)
    assert :ok = Schedules.cancel(id, ctx.opts)
  end

  defp legacy_start(%{repo: repo, opts: opts, due: due}, namespace) do
    {:ok, id} = Continuum.schedule_at(Flow, 7, due, [namespace: "billing"] ++ opts)
    {:ok, %{run_id: run_id}} = Schedules.get(id, opts)

    repo.update_all(from(s in Schedule, where: s.id == ^id),
      set: [state: "starting", attempt: 11, claimed_at: DateTime.add(due, -60)]
    )

    instance = opts[:instance]
    journal = Instance.journal(instance)

    :ok =
      journal.start_run(instance, run_id, Flow, 7,
        namespace: namespace,
        idempotency_key: "schedule:#{id}"
      )

    {id, run_id}
  end

  defp drain_reclaim(%{opts: opts}, id) do
    runner = stall_claim(id, 12, opts)
    drain = begin_drain(opts)
    resume_claim(runner, id)
    assert {:ok, %{abandoned_claim_count: 0}} = Task.await(drain)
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

    before_claim = SQL.now(repo)
    assert {:ok, 2} = ScheduleRunner.dispatch_once(opts)
    after_retry = SQL.now(repo)
    assert {:ok, %{run_id: run, state: :started}} = Schedules.get(good, opts)
    assert {:ok, %{result: :good}} = Continuum.await(run, 5_000, opts)

    assert {:ok, %{state: :scheduled, attempt: 1, input_error: :undecodable} = row} =
             Schedules.get(bad, opts)

    assert row.last_error =~ "undecodable"
    assert DateTime.diff(row.scheduled_at, before_claim, :millisecond) >= 5_000
    assert DateTime.diff(row.scheduled_at, after_retry, :millisecond) <= 7_000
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
