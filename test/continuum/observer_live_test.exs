defmodule Continuum.ObserverLiveTest do
  use Continuum.Test.ConnCase, async: false

  defmodule SideEffectFlow do
    use Continuum.Workflow, version: 1

    def run(input) do
      Continuum.side_effect(fn -> {:ok, input.value} end)
    end
  end

  defmodule SignalFlow do
    use Continuum.Workflow, version: 1

    def run(_input) do
      await(signal(:approve))
    end
  end

  defmodule TimerFlow do
    use Continuum.Workflow, version: 1

    def run(_input) do
      timer(seconds(60))
      :done
    end
  end

  test "runs index renders and updates after a run starts" do
    {:ok, view, html} = live(build_conn(), "/continuum")
    assert html =~ "No runs found"

    {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 42})
    assert {:ok, %{state: :completed, result: {:ok, 42}}} = await_postgres(run_id)

    assert_eventually(fn ->
      html = render(view)
      html =~ run_id and html =~ "completed" and html =~ "SideEffectFlow"
    end)

    html =
      view
      |> form("#co-runs-filter", filters: %{search: "", state: "running", workflow: ""})
      |> render_change()

    refute html =~ run_id

    html =
      view
      |> form("#co-runs-filter", filters: %{search: "", state: "completed", workflow: ""})
      |> render_change()

    assert html =~ run_id
  end

  test "a root mount keeps links and namespace patches on the local host" do
    {:ok, id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 7}, namespace: "retail")
    assert {:ok, _} = await_postgres(id)

    {:ok, runs, _} = live(build_conn(), "/")
    runs |> form("#co-namespace", namespace: "retail") |> render_change()
    assert_patch(runs, "/?namespace=retail")
    assert has_element?(runs, ~s(a[href="/runs/#{id}"]))
    assert has_element?(runs, ~s(a[href="/schedules?namespace=retail"]))
    assert has_element?(runs, ~s(a[href="/health"]))

    {:ok, detail, _} = live(build_conn(), "/runs/#{id}")
    assert has_element?(detail, ~s(a[href="/?namespace=retail"]))
    {:ok, schedules, _} = live(build_conn(), "/schedules")
    schedules |> form("#co-namespace", namespace: "retail") |> render_change()
    assert_patch(schedules, "/schedules?namespace=retail")
    {:ok, health, _} = live(build_conn(), "/health")
    assert has_element?(health, ~s(a[href="/"]))
  end

  test "health panel renders the shared operational report" do
    {:ok, _view, html} = live(build_conn(), "/continuum/health")

    assert html =~ "Operational health"
    assert html =~ "Runtime readiness"
    assert html =~ "Missing partitions"
    assert html =~ "Default partition rows"
    assert html =~ "Active and suspended runs"
    assert html =~ "Run leases"
    assert html =~ "Activities and signals"
  end

  test "runs index shows cancelled runs in the cancelled filter" do
    {:ok, run_id} = Continuum.Test.start_postgres(TimerFlow, %{})
    wait_for_event(run_id, "timer_started")

    assert :ok = Continuum.Observer.cancel_run(run_id)

    assert {:error, %{state: :cancelled, error: :cancelled}} =
             Continuum.await(run_id, 1_000, journal: Continuum.Runtime.Journal.Postgres)

    {:ok, view, _html} = live(build_conn(), "/continuum")

    html =
      view
      |> form("#co-runs-filter", filters: %{search: "", state: "cancelled", workflow: ""})
      |> render_change()

    assert html =~ run_id
    assert html =~ "cancelled"

    html =
      view
      |> form("#co-runs-filter", filters: %{search: run_id, state: "failed", workflow: ""})
      |> render_change()

    assert html =~ "No runs found"
  end

  test "run detail renders the event timeline" do
    {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 5})
    assert {:ok, %{state: :completed, result: {:ok, 5}}} = await_postgres(run_id)

    {:ok, _view, html} = live(build_conn(), "/continuum/runs/#{run_id}")

    assert html =~ run_id
    assert html =~ "SideEffectFlow"
    assert html =~ "side_effect"
    assert html =~ "payload"
    assert html =~ ~s(<details class="co-payload">)
  end

  test "run detail renders asynchronous replay diagnostics" do
    {:ok, id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 17})
    assert {:ok, _} = await_postgres(id)
    {:ok, view, _html} = live(build_conn(), "/continuum/runs/#{id}")
    view |> element("#co-replay-run") |> render_click()
    html = render_async(view)
    assert html =~ "Stored result agreement"
    assert html =~ "Matches"
    assert html =~ "Not used"
    assert has_element?(view, "#co-replay-result")
    assert has_element?(view, "#co-replay-detail")
  end

  test "host authorization hooks protect replay access on the run page" do
    {:ok, id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 18})
    assert {:ok, _} = await_postgres(id)

    assert {:error, {:redirect, %{to: "/login"}}} =
             live(build_conn(), "/guarded-continuum/runs/#{id}")

    conn = init_test_session(build_conn(), %{"observer_allowed" => true})
    {:ok, view, _html} = live(conn, "/guarded-continuum/runs/#{id}")
    view |> element("#co-replay-run") |> render_click()
    assert render_async(view) =~ "Matches"
  end

  test "run detail renders latest activity progress" do
    {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 5})
    assert {:ok, %{state: :completed}} = await_postgres(run_id)
    now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

    Repo.insert!(%Continuum.Schema.ActivityTask{
      id: Ecto.UUID.generate(),
      run_id: run_id,
      seq: 1,
      mfa: :erlang.term_to_binary(%{mfa: {__MODULE__, :work, []}}),
      attempt: 1,
      state: "completed",
      scheduled_at: now,
      available_at: now,
      last_heartbeat_at: now,
      heartbeat_details: :erlang.term_to_binary(%{percent: 77})
    })

    {:ok, _view, html} = live(build_conn(), "/continuum/runs/#{run_id}")

    assert html =~ "Activities"
    assert html =~ "Last heartbeat"
    assert html =~ "percent"
    assert html =~ "77"
  end

  test "a redactor can replace an entire activity without exposing arguments or progress" do
    {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 5})
    assert {:ok, %{state: :completed}} = await_postgres(run_id)
    now = DateTime.utc_now()

    Repo.insert!(%Continuum.Schema.ActivityTask{
      id: Ecto.UUID.generate(),
      run_id: run_id,
      seq: 1,
      mfa: :erlang.term_to_binary(%{mfa: {__MODULE__, :work, ["private argument"]}}),
      attempt: 1,
      state: "completed",
      scheduled_at: now,
      available_at: now,
      last_heartbeat_at: now,
      heartbeat_details: :erlang.term_to_binary("private progress")
    })

    previous = Application.fetch_env(:continuum, :observer_redactor)
    Application.put_env(:continuum, :observer_redactor, fn _ -> :redacted end)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:continuum, :observer_redactor, value)
        :error -> Application.delete_env(:continuum, :observer_redactor)
      end
    end)

    assert {:ok, [%{mfa: :redacted, heartbeat_details: :redacted}]} =
             Continuum.Observer.list_activity_tasks(run_id)

    {:ok, _view, html} = live(build_conn(), "/continuum/runs/#{run_id}")
    assert html =~ "Last heartbeat"
    assert html =~ ":redacted"
    refute html =~ "private argument"
    refute html =~ "private progress"
  end

  test "run detail renders valid lineage links" do
    run_ids =
      for value <- 1..4 do
        {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: value})
        assert {:ok, %{state: :completed}} = await_postgres(run_id)
        run_id
      end

    [run_id, parent_id, previous_id, successor_id] = run_ids

    Repo.update_all(
      from(r in Continuum.Schema.Run, where: r.id == ^run_id),
      set: [parent_run_id: parent_id, continued_from_run_id: previous_id]
    )

    Repo.update_all(
      from(r in Continuum.Schema.Run, where: r.id == ^successor_id),
      set: [continued_from_run_id: run_id]
    )

    {:ok, _view, html} = live(build_conn(), "/continuum/runs/#{run_id}")

    for linked_id <- [parent_id, previous_id, successor_id] do
      assert html =~ ~s(href="/continuum/runs/#{linked_id}")
      refute html =~ ~s(href="/continuum/#{linked_id}")
    end
  end

  test "an uppercase PostgreSQL link uses the stored ID for wait hints and live updates" do
    {:ok, id} = Continuum.Test.start_postgres(SignalFlow, %{}, namespace: "retail")
    :ok = Continuum.Test.drive_until_state(id, [:suspended])
    {:ok, view, html} = live(build_conn(), "/retail/runs/#{String.upcase(id)}")
    assert html =~ id
    assert html =~ "Waiting for signal"
    assert has_element?(view, "#co-cancel-run")

    assert :ok = Continuum.Observer.cancel_run(id, namespace: "retail")
    assert_eventually(fn -> render(view) =~ "cancelled" end)
    refute has_element?(view, "#co-cancel-run")
  end

  test "run detail sends a signal and refreshes the timeline" do
    {:ok, run_id} = Continuum.Test.start_postgres(SignalFlow, %{})
    wait_for_event(run_id, "signal_awaited")

    {:ok, view, html} = live(build_conn(), "/continuum/runs/#{run_id}")
    assert html =~ "signal_awaited"

    view
    |> form("#co-signal-form", signal: %{name: "approve", payload: ~s({"ok":true})})
    |> render_submit()

    assert {:ok, %{state: :completed, result: %{"ok" => true}}} = await_postgres(run_id)

    assert_eventually(fn ->
      html = render(view)
      html =~ "completed" and html =~ "signal_received"
    end)
  end

  test "run detail shows suspended transition through runs-topic subscription" do
    {:ok, run_id} = Continuum.Test.start_postgres(TimerFlow, %{})
    {:ok, view, _html} = live(build_conn(), "/continuum/runs/#{run_id}")

    wait_for_event(run_id, "timer_started")

    assert_eventually(fn ->
      render(view) =~ "suspended"
    end)
  end

  test "run detail cancels a suspended run" do
    {:ok, run_id} = Continuum.Test.start_postgres(TimerFlow, %{})
    wait_for_event(run_id, "timer_started")

    {:ok, view, html} = live(build_conn(), "/continuum/runs/#{run_id}")
    assert html =~ "timer_started"

    view
    |> element("#co-cancel-run")
    |> render_click()

    assert {:error, %{state: :cancelled, error: :cancelled}} =
             Continuum.await(run_id, 1_000, journal: Continuum.Runtime.Journal.Postgres)

    assert_eventually(fn ->
      render(view) =~ "cancelled"
    end)
  end

  test "mounted observer can target a named instance" do
    name = :observer_named_instance

    children =
      Continuum.children(
        name: name,
        repo: Continuum.Test.Repo,
        recovery: false,
        dispatcher: false,
        activity_dispatcher: false,
        timer_wheel: false,
        signal_router: false
      )

    start_supervised!(%{
      id: {Supervisor, name},
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
      type: :supervisor
    })

    {:ok, run_id} =
      Continuum.Test.start_postgres(SideEffectFlow, %{value: 9}, instance: name)

    assert {:ok, %{state: :completed, result: {:ok, 9}}} =
             Continuum.await(run_id, 1_000,
               journal: Continuum.Runtime.Journal.Postgres,
               instance: name
             )

    {:ok, _view, html} = live(build_conn(), "/named-continuum")

    assert html =~ run_id
    assert html =~ "observer_named_instance"
  end

  defp await_postgres(run_id) do
    Continuum.await(run_id, 1_000, journal: Continuum.Runtime.Journal.Postgres)
  end

  defp wait_for_event(run_id, event_type) do
    assert_eventually(fn ->
      Repo.exists?(
        from(e in Continuum.Schema.Event,
          where: e.run_id == ^run_id and e.event_type == ^event_type
        )
      )
    end)
  end

  defp assert_eventually(fun, attempts \\ 50)

  defp assert_eventually(fun, attempts) when attempts > 0 do
    if fun.() do
      :ok
    else
      Process.sleep(10)
      assert_eventually(fun, attempts - 1)
    end
  end

  defp assert_eventually(_fun, 0), do: flunk("condition did not become true")
end
