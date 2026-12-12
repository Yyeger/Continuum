defmodule Continuum.ObserverDashboardTest do
  use Continuum.Test.ConnCase, async: false

  alias Continuum.Runtime.ActivityWorker.Dispatcher
  alias Continuum.Runtime.Journal.Postgres
  alias Continuum.Schema.{ActivityOperation, ActivityTask, Event, Run, Schedule, Signal}

  defmodule Review do
    use Continuum.Workflow, version: 1
    def run(_), do: await(signal(:approve))
  end

  defmodule Completed do
    use Continuum.Workflow, version: 1
    def run(input), do: Continuum.side_effect(fn -> input end)
  end

  defmodule Unavailable do
    use Continuum.Activity, retry: [max_attempts: 1]
    def run(_), do: raise("service unavailable")
  end

  defmodule FailingFlow do
    use Continuum.Workflow, version: 1

    def run(input) do
      {:ok, result} = activity(Unavailable.run(input))
      result
    end
  end

  test "namespace selection resets pagination and counts all filtered rows" do
    retail = completed("retail")
    enterprise = completed("enterprise")

    for _ <- 1..25 do
      Repo.insert!(%Run{
        id: Ecto.UUID.generate(),
        namespace: "retail",
        workflow: "Other",
        version_hash: "hash",
        state: "completed",
        input: :erlang.term_to_binary(%{}),
        started_at: DateTime.utc_now()
      })
    end

    {:ok, view, html} = live(build_conn(), "/continuum")
    assert html =~ "enterprise" and html =~ "retail"
    refute html =~ enterprise

    view |> form("#co-namespace", namespace: "retail") |> render_change()
    assert_patch(view, "/continuum?namespace=retail")
    assert has_element?(view, "#co-count-completed strong", "26")
    view |> element("button[phx-value-direction=next]") |> render_click()
    assert render(view) =~ "Page 2"

    view |> form("#co-runs-filter", filters: %{workflow: "Completed"}) |> render_change()
    assert has_element?(view, "#co-count-completed strong", "1")
    assert render(view) =~ retail
    refute render(view) =~ enterprise
    view |> element("#co-count-failed") |> render_click()
    assert render(view) =~ "No runs found"
    view |> form("#co-namespace", namespace: "enterprise") |> render_change()
    assert render(view) =~ enterprise
    refute render(view) =~ retail
  end

  test "host grants narrow router grants on the index, run, replay and global health" do
    permitted = completed("retail")
    hidden = completed("enterprise")
    outside = completed("outside")

    {:ok, view, html} = live(build_conn(), "/retail?namespace=enterprise")
    assert html =~ permitted
    refute html =~ hidden or html =~ outside or html =~ "Operational health"
    refute has_element?(view, "option[value=enterprise]")
    refute has_element?(view, "option[value=outside]")
    render_change(view, "namespace", %{"namespace" => "enterprise"})
    refute render(view) =~ hidden

    {:ok, denied, html} = live(build_conn(), "/retail/runs/#{hidden}?namespace=retail")
    assert html =~ "Run not found"
    refute html =~ hidden
    render_click(denied, "replay")
    refute has_element?(denied, "#co-replay-result")
    assert {:error, :not_found} = Continuum.Observer.list_events(hidden, namespace: "retail")

    assert {:error, :not_found} =
             Continuum.Observer.list_activity_tasks(hidden, namespace: "retail")

    assert {:error, :not_found} = Continuum.Observer.replay_report(hidden, namespace: "retail")
    assert {:error, {:redirect, %{to: "/retail"}}} = live(build_conn(), "/retail/health")

    {:ok, _, html} = live(build_conn(), "/empty?namespace=retail")
    assert html =~ "No namespaces available"
    refute html =~ permitted
    {:ok, _, html} = live(build_conn(), "/empty/schedules")
    assert html =~ "No namespaces available"
  end

  test "execution tree links children in the run namespace only" do
    parent = completed("retail")
    child = completed("retail")
    outside = completed("enterprise")

    Repo.update_all(from(r in Run, where: r.id in ^[child, outside]),
      set: [parent_run_id: parent]
    )

    {:ok, view, html} = live(build_conn(), "/retail/runs/#{parent}")
    assert html =~ "Execution tree"
    assert has_element?(view, ~s(a[href="/retail/runs/#{child}"]))
    refute html =~ outside
  end

  test "read-only router and host hooks block forged run and repair actions but permit replay" do
    {:ok, id} = Continuum.Test.start_postgres(Review, %{}, namespace: "retail")
    wait_for(id, "signal_awaited")
    assert_eventually(fn -> Repo.get!(Run, id).state == "suspended" end)
    hidden = completed("enterprise")

    viewers =
      for route <- ["/read", "/viewer"] do
        {:ok, view, html} = live(build_conn(), "#{route}/runs/#{id}")
        assert html =~ "Waiting for signal"
        assert html =~ "Read only"
        refute has_element?(view, "#co-signal-form")
        refute has_element?(view, "#co-cancel-run")
        render_click(view, "cancel")
        render_submit(view, "signal", %{"signal" => %{"name" => "approve", "payload" => "true"}})
        assert Repo.get!(Run, id).state == "suspended"
        refute Repo.exists?(Signal)
        view |> element("#co-replay-run") |> render_click()
        assert render_async(view) =~ "Stored result agreement"

        {:ok, health, _} = live(build_conn(), "#{route}/health")
        refute has_element?(health, "button[phx-click=repair]")
        render_click(health, "repair", %{"action" => "wake", "target" => id})
        refute has_element?(health, "#co-repair-confirm")
        render_click(health, "confirm_repair")
        view
      end

    {:ok, blocked, _} = live(build_conn(), "/retail/runs/#{hidden}")
    assert render_click(blocked, "cancel") =~ "Run not found"
    assert :ok = Continuum.Observer.cancel_run(id, namespace: "retail")
    Enum.each(viewers, fn view -> assert render(view) =~ "cancelled" end)
  end

  test "manual retry requires a server-side preview for the displayed task and audited confirmation" do
    {:ok, run_id} =
      Continuum.Test.start_postgres(FailingFlow, "private argument", namespace: "retail")

    wait_for(run_id, "activity_scheduled")
    assert {:ok, 1} = Dispatcher.dispatch_once(owner: "observer", batch_size: 1)
    assert {:error, %{state: :failed}} = Continuum.await(run_id, 2_000, journal: Postgres)
    task = Repo.one!(ActivityTask)
    params = %{"task_id" => task.id, "reason" => "service restored"}

    {:ok, viewer, html} = live(build_conn(), "/read/runs/#{run_id}")
    assert html =~ "Attempt 1" and html =~ "discarded"
    refute has_element?(viewer, "form[phx-submit=preview-retry]")
    render_submit(viewer, "preview-retry", params)
    render_click(viewer, "confirm-retry")

    {:ok, view, _} = live(build_conn(), "/retail/runs/#{run_id}")
    render_click(view, "confirm-retry", params)
    assert Repo.aggregate(ActivityTask, :count) == 1
    refute Repo.exists?(ActivityOperation)

    html = render_submit(view, "preview-retry", %{params | "task_id" => Ecto.UUID.generate()})
    refute html =~ "Confirm retry"

    view |> form("#co-retry-#{task.id}", reason: params["reason"]) |> render_submit()
    assert has_element?(view, "#co-retry-plan", "service restored")
    assert has_element?(view, "#co-retry-plan", "max_attempts")
    refute render(element(view, "#co-retry-plan")) =~ "private argument"
    refute Repo.exists?(ActivityOperation)
    view |> element("#co-confirm-retry") |> render_click()
    assert Repo.aggregate(ActivityTask, :count) == 2
    assert Repo.one!(ActivityOperation).operator == "retail-ops"
    assert Repo.one!(ActivityOperation).reason == "service restored"
    assert render(view) =~ "activity_retry_scheduled"
    render_click(view, "confirm-retry")
    assert Repo.aggregate(ActivityTask, :count) == 2
  end

  test "calendar definitions show the local rule, zone and latest generation error" do
    {:ok, id} =
      Continuum.schedule_cron(Completed, "private input", "0 9 1 * *",
        time_zone: "Etc/UTC",
        namespace: "retail",
        overlap: :skip,
        missed: :skip
      )

    Repo.update_all(Continuum.Schema.RecurringSchedule,
      set: [state: "paused", last_error: "time_zone_not_found"]
    )

    {:ok, view, _} = live(build_conn(), "/continuum/schedules?namespace=retail")
    card = element(view, "#co-definition-#{id}") |> render()
    assert card =~ "0 9 1 * *" and card =~ "Etc/UTC"
    assert card =~ "Run latest"
    assert card =~ "time_zone_not_found"
    refute card =~ "60000 ms" or card =~ "private input"
  end

  test "schedule inspection is scoped and pause, resume and preview obey host permissions" do
    id = definition("retail")
    hidden = definition("enterprise")
    {:ok, queued} = Continuum.schedule_at(Completed, %{}, DateTime.utc_now(), namespace: "retail")
    {:ok, view, html} = live(build_conn(), "/retail/schedules?namespace=enterprise")
    assert html =~ id and html =~ queued
    refute html =~ hidden or html =~ "private input"

    render_click(view, "pause", %{"id" => hidden})
    assert {:ok, %{state: "active"}} = Continuum.Schedules.get_recurring(hidden)
    view |> element("#co-definition-#{id} button[phx-click=pause]") |> render_click()
    assert {:ok, %{state: "paused"}} = Continuum.Schedules.get_recurring(id)
    view |> element("#co-definition-#{id} button[phx-click=resume]") |> render_click()
    assert {:ok, %{state: "active"}} = Continuum.Schedules.get_recurring(id)

    {:ok, viewer, _} = live(build_conn(), "/read/schedules?namespace=retail")
    refute has_element?(viewer, "button[phx-click=pause]")
    render_click(viewer, "pause", %{"id" => id})
    assert {:ok, %{state: "active"}} = Continuum.Schedules.get_recurring(id)

    viewer
    |> form("#co-preview-#{id}", from: "2020-01-01T10:00", until: "2020-01-01T11:00")
    |> render_submit()

    assert has_element?(viewer, ".co-preview", "2020-01-01T10:00:00")
    assert has_element?(viewer, ".co-preview", "scheduled")
    assert Repo.aggregate(Schedule, :count) == 1
  end

  defp definition(namespace) do
    {:ok, id} =
      Continuum.schedule_every(Completed, "private input", 3_600_000,
        namespace: namespace,
        overlap: :allow,
        missed: :skip,
        starts_at: ~U[2030-01-01 10:00:00.000000Z]
      )

    id
  end

  defp completed(namespace) do
    {:ok, id} = Continuum.Test.start_postgres(Completed, %{}, namespace: namespace)
    assert {:ok, _} = Continuum.await(id, 1_000, journal: Postgres)
    id
  end

  defp wait_for(id, type),
    do:
      assert_eventually(fn ->
        Repo.exists?(from(e in Event, where: e.run_id == ^id and e.event_type == ^type))
      end)

  defp assert_eventually(fun, attempts \\ 100)
  defp assert_eventually(fun, 0), do: assert(fun.())

  defp assert_eventually(fun, attempts) do
    unless fun.() do
      Process.sleep(10)
      assert_eventually(fun, attempts - 1)
    end
  end
end

defmodule Continuum.ObserverDashboardSQLiteTest do
  use Continuum.Test.SQLiteCase

  alias Continuum.Observer.{Dashboard, Scope}
  alias Continuum.Schema.{Event, Run, Schedule}

  test "namespace discovery, waits and counts also use the selected SQLite repo" do
    instance = Continuum.Runtime.Instance.new(name: :observer_sqlite, repo: SQLiteRepo)
    scope = Scope.new(%{"instance" => instance}, %{})
    id = Ecto.UUID.generate()

    SQLiteRepo.insert!(%Run{
      id: id,
      namespace: "retail",
      workflow: "Review",
      version_hash: "hash",
      state: "suspended",
      input: :erlang.term_to_binary(%{}),
      started_at: DateTime.utc_now()
    })

    SQLiteRepo.insert!(%Event{
      run_id: id,
      seq: 0,
      event_type: "signal_awaited",
      payload: :erlang.term_to_binary(%{}),
      inserted_at: DateTime.utc_now()
    })

    SQLiteRepo.insert!(%Schedule{
      id: Ecto.UUID.generate(),
      namespace: "billing",
      workflow: "Invoice",
      version_hash: "hash",
      input: :erlang.term_to_binary(%{}),
      run_id: Ecto.UUID.generate(),
      state: "scheduled",
      scheduled_at: DateTime.utc_now(),
      inserted_at: DateTime.utc_now()
    })

    assert Scope.choices(scope) == ["default", "billing", "retail"]
    assert Scope.run_namespace(scope, id) == "retail"

    assert {:ok, %{"suspended" => 1}} =
             Continuum.Query.counts_by_state(instance: instance, namespace: "retail")

    assert {:ok, %{entries: runs}} =
             Continuum.Observer.list_runs(instance: instance, namespace: "retail")

    assert Dashboard.waits(instance, runs) == %{id => "Signal"}
    assert %{queued: [%{workflow: "Invoice"}]} = Dashboard.schedules(instance, "billing", nil)
    assert %{queued: []} = Dashboard.schedules(instance, "retail", nil)
  end
end
