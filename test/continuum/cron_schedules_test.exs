defmodule Continuum.CronSchedulesTest do
  use Continuum.Test.DataCase,
    async: false,
    parameterize: [%{repo: Continuum.Test.Repo}, %{repo: Continuum.Test.SQLiteRepo, sqlite: true}]

  alias Continuum.{RecurringSchedules, Schedules}
  alias Continuum.RecurringSchedules.Cron
  alias Continuum.Runtime.{Instance, Journal, ScheduleRunner}
  alias Continuum.Schema.{RecurringSchedule, Schedule}
  alias Continuum.Test.{SQLiteCase, SQLiteRepo}

  defmodule Flow do
    use Continuum.Workflow
    def run(input), do: input
  end

  # Simulate a timezone release introducing a new base offset for Rome.
  defmodule RevisedZone do
    @behaviour Calendar.TimeZoneDatabase

    @period %{utc_offset: 7200, std_offset: 0, zone_abbr: "CEST"}

    @impl true
    def time_zone_period_from_utc_iso_days(_, "Europe/Rome"), do: {:ok, @period}

    defdelegate time_zone_period_from_utc_iso_days(days, zone), to: TimeZoneInfo.TimeZoneDatabase

    @impl true
    def time_zone_periods_from_wall_datetime(_, "Europe/Rome"), do: {:ok, @period}

    defdelegate time_zone_periods_from_wall_datetime(at, zone), to: TimeZoneInfo.TimeZoneDatabase
  end

  defmodule OfflineZone do
    @behaviour Calendar.TimeZoneDatabase

    @impl true
    def time_zone_period_from_utc_iso_days(_, _), do: raise("timezone service offline")

    @impl true
    def time_zone_periods_from_wall_datetime(_, _), do: exit(:noproc)
  end

  defmodule IntermittentZone do
    @behaviour Calendar.TimeZoneDatabase

    def fail_next_wall_lookup, do: Process.put(__MODULE__, true)

    @impl true
    defdelegate time_zone_period_from_utc_iso_days(days, zone), to: TimeZoneInfo.TimeZoneDatabase

    @impl true
    def time_zone_periods_from_wall_datetime(at, zone) do
      if Process.delete(__MODULE__), do: exit(:noproc)
      TimeZoneInfo.TimeZoneDatabase.time_zone_periods_from_wall_datetime(at, zone)
    end
  end

  setup %{repo: repo} do
    if repo == SQLiteRepo, do: SQLiteCase.reset!()
    previous = Calendar.get_time_zone_database()
    Calendar.put_time_zone_database(TimeZoneInfo.TimeZoneDatabase)
    on_exit(fn -> Calendar.put_time_zone_database(previous) end)
    instance = %{Instance.default() | repo: repo, journal: Journal.for_repo(repo)}
    opts = [instance: instance, time_zone: "Europe/Rome", overlap: :allow, missed: :catch_up]
    %{instance: instance, opts: opts}
  end

  test "monthly local billing keeps 09:00 through the offset change and bounds catch-up", %{
    instance: instance,
    opts: opts,
    repo: repo
  } do
    opts = [starts_at: ~U[2024-03-01 08:00:00Z], max_catch_up: 2, namespace: "billing"] ++ opts
    assert {:ok, id} = Continuum.schedule_cron(Flow, 42, "0 9 1 * *", opts)

    assert {:ok, %{cron_expression: "0 9 1 * *", every_ms: nil, time_zone: "Europe/Rome"}} =
             Schedules.get_recurring(id, opts)

    assert {:error, :not_found} = Schedules.pause_recurring(id, [namespace: "other"] ++ opts)
    assert {:ok, 2} = RecurringSchedules.materialize(instance, 25)

    assert [
             {~U[2024-03-01 08:00:00.000000Z], "scheduled"},
             {~U[2024-04-01 07:00:00.000000Z], "scheduled"}
           ] = occurrences(repo, id)

    assert {:ok, %{next_occurrence_at: ~U[2024-05-01 07:00:00.000000Z]}} =
             Schedules.get_recurring(id, opts)

    assert {:ok, 1} = RecurringSchedules.materialize(instance, 1)

    :ok = Schedules.pause_recurring(id, opts)
    assert {:ok, 0} = RecurringSchedules.materialize(instance, 20)
    assert {:ok, 3} = ScheduleRunner.dispatch_once(opts)
    {:ok, %{entries: entries}} = Schedules.list_occurrences(id, opts)

    for row <- entries do
      assert row.namespace == "billing"
      assert row.state == "started"
      assert {:ok, %{result: 42}} = Continuum.await(row.run_id, 5_000, opts)
    end
  end

  test "nonexistent local times are omitted and repeated ones occur only at the first instant", %{
    opts: opts,
    instance: instance,
    repo: repo
  } do
    for {starts_at, expected} <- [
          {~U[2024-03-30 00:00:00Z],
           [~U[2024-03-30 01:30:00.000000Z], ~U[2024-04-01 00:30:00.000000Z]]},
          {~U[2024-10-27 00:00:00Z],
           [~U[2024-10-27 00:30:00.000000Z], ~U[2024-10-28 01:30:00.000000Z]]}
        ] do
      opts = [starts_at: starts_at, overlap: :skip] ++ Keyword.delete(opts, :overlap)
      assert {:ok, id} = Continuum.schedule_cron(Flow, nil, "30 2 * * *", opts)
      assert {:ok, 2} = RecurringSchedules.materialize(instance, 2)
      assert occurrences(repo, id) == Enum.zip(expected, ["scheduled", "skipped"])
      assert :ok = Schedules.pause_recurring(id, opts)
    end
  end

  test "coalescing skips downtime without generating each missed minute", %{
    opts: opts,
    instance: instance,
    repo: repo
  } do
    opts = [starts_at: ~U[1999-01-01 00:00:00Z], missed: :skip] ++ Keyword.delete(opts, :missed)
    {:ok, id} = Continuum.schedule_cron(Flow, nil, "* * * * *", opts)
    :ok = Schedules.pause_recurring(id, opts)
    :ok = Schedules.resume_recurring(id, opts)
    assert {:ok, 1} = RecurringSchedules.materialize(instance, 10)
    assert [{at, "scheduled"}] = occurrences(repo, id)
    assert DateTime.diff(DateTime.utc_now(), at) in -1..61
    {:ok, definition} = Schedules.get_recurring(id, opts)

    # In the repeated hour the latest first-fold occurrence is 02:59 CEST,
    # even at 02:15 CET. The next local time to run is 03:00 CET.
    definition = %{definition | next_occurrence_at: ~U[2024-10-26 00:00:00Z]}

    assert {:ok, [~U[2024-10-27 00:59:00.000000Z]], ~U[2024-10-27 02:00:00.000000Z]} =
             Cron.due(definition, ~U[2024-10-27 01:15:00Z], 25)
  end

  test "coalescing includes the first midnight when clocks roll back to the previous day" do
    definition = %{
      cron_expression: "0 0 * * *",
      time_zone: "America/St_Johns",
      missed_policy: "skip",
      next_occurrence_at: ~U[2006-10-27 02:30:00.000000Z]
    }

    # 23:15 on October 28 after the first October 29 midnight.
    now = ~U[2006-10-29 02:45:00.000000Z]

    assert {:ok, [~U[2006-10-29 02:30:00.000000Z]], ~U[2006-10-30 03:30:00.000000Z]} =
             Cron.due(definition, now, 10)
  end

  test "coalescing pauses on a transient ambiguity lookup error without emitting an older slot",
       %{
         opts: opts,
         instance: instance,
         repo: repo
       } do
    opts = Keyword.merge(opts, starts_at: ~U[2024-10-26 00:00:00Z], missed: :skip)
    {:ok, id} = Continuum.schedule_cron(Flow, nil, "* * * * *", opts)
    {:ok, %{next_occurrence_at: cursor} = definition} = Schedules.get_recurring(id, opts)
    Calendar.put_time_zone_database(IntermittentZone)

    # At the second 02:15 in Rome, falling back to an ordinary wall-clock
    # search would emit the first 02:15 and leave another 44 minutes due.
    now = ~U[2024-10-27 01:15:00Z]
    IntermittentZone.fail_next_wall_lookup()

    assert {:error, {:invalid_time_zone, :time_zone_database_unavailable}} =
             Cron.due(definition, now, 25)

    assert {:ok, [~U[2024-10-27 00:59:00.000000Z]], ~U[2024-10-27 02:00:00.000000Z]} =
             Cron.due(definition, now, 25)

    IntermittentZone.fail_next_wall_lookup()
    assert {:ok, 0} = RecurringSchedules.materialize(instance, 25)
    assert [] == occurrences(repo, id)

    assert {:ok, %{state: "paused", next_occurrence_at: ^cursor, last_error: error}} =
             Schedules.get_recurring(id, opts)

    assert error =~ "time_zone_database_unavailable"
  end

  test "cron backfills share DST rules and UTC occurrence identity with live generation", %{
    opts: opts,
    repo: repo
  } do
    opts = [starts_at: ~U[2024-11-01 00:00:00Z]] ++ opts
    {:ok, id} = Continuum.schedule_cron(Flow, 7, "30 2 * * *", opts)
    :ok = Schedules.pause_recurring(id, opts)
    first = ~U[2024-10-27 00:30:00Z]
    last = ~U[2024-10-28 01:29:59Z]

    assert {:ok, %{mode: :preview, entries: [%{occurrence_at: ~U[2024-10-27 00:30:00.000000Z]}]}} =
             Schedules.backfill(id, first, last, opts)

    assert [] == occurrences(repo, id)

    for status <- [:scheduled, :existing] do
      assert {:ok, %{entries: [%{status: ^status}]}} =
               Schedules.backfill(id, first, last, [execute: true] ++ opts)
    end

    assert [{~U[2024-10-27 00:30:00.000000Z], "scheduled"}] = occurrences(repo, id)

    assert {:ok, %{next_occurrence_at: ~U[2024-11-01 01:30:00.000000Z]}} =
             Schedules.get_recurring(id, opts)

    assert {:error, :too_many_occurrences} =
             Schedules.backfill(id, ~U[2024-01-01 00:00:00Z], last, opts)
  end

  test "updated timezone data affects future slots while preserving the committed UTC cursor", %{
    opts: opts,
    instance: instance,
    repo: repo
  } do
    opts = [starts_at: ~U[2024-01-01 00:00:00Z]] ++ opts
    {:ok, id} = Continuum.schedule_cron(Flow, nil, "0 9 1 * *", opts)
    assert {:ok, 1} = RecurringSchedules.materialize(instance, 1)

    Calendar.put_time_zone_database(RevisedZone)
    assert {:ok, 2} = RecurringSchedules.materialize(instance, 2)

    assert [
             {~U[2024-01-01 08:00:00.000000Z], "scheduled"},
             {~U[2024-02-01 08:00:00.000000Z], "scheduled"},
             {~U[2024-03-01 07:00:00.000000Z], "scheduled"}
           ] = occurrences(repo, id)
  end

  test "a failing host timezone provider cannot block other definitions in the same poll", %{
    opts: opts,
    instance: instance,
    repo: repo
  } do
    opts = [starts_at: ~U[2024-01-01 00:00:00Z], max_catch_up: 1] ++ opts
    {:ok, id} = Continuum.schedule_cron(Flow, nil, "0 9 1 * *", opts)
    Calendar.put_time_zone_database(OfflineZone)
    {:ok, utc} = Continuum.schedule_cron(Flow, nil, "0 9 1 * *", Keyword.delete(opts, :time_zone))

    {:ok, interval} = Continuum.schedule_every(Flow, nil, 1_321, Keyword.delete(opts, :time_zone))

    assert {:error, {:invalid_time_zone, :time_zone_database_unavailable}} =
             Continuum.schedule_cron(Flow, nil, "0 9 1 * *", opts)

    assert {:ok, 2} = RecurringSchedules.materialize(instance, 10)
    assert [{_, "scheduled"}] = occurrences(repo, interval)
    assert [{_, "scheduled"}] = occurrences(repo, utc)
    assert [] = occurrences(repo, id)
    assert {:ok, %{state: "paused", last_error: error}} = Schedules.get_recurring(id, opts)
    assert error =~ "time_zone_database_unavailable"
  end

  test "unavailable timezone data pauses just the affected rule and preserves its UTC cursor", %{
    opts: opts,
    instance: instance,
    repo: repo
  } do
    opts = [starts_at: ~U[2024-01-01 00:00:00Z], max_catch_up: 1] ++ opts
    {:ok, id} = Continuum.schedule_cron(Flow, nil, "0 9 1 * *", opts)
    {:ok, utc} = Continuum.schedule_cron(Flow, nil, "0 9 1 * *", Keyword.delete(opts, :time_zone))
    Calendar.put_time_zone_database(Calendar.UTCOnlyTimeZoneDatabase)
    assert {:ok, 1} = RecurringSchedules.materialize(instance, 10)
    assert [{_, "scheduled"}] = occurrences(repo, utc)
    assert [] = occurrences(repo, id)

    assert {:ok, %{state: "paused", last_error: error, next_occurrence_at: cursor}} =
             Schedules.get_recurring(id, opts)

    assert error =~ "invalid_time_zone"
    assert cursor == ~U[2024-01-01 08:00:00.000000Z]

    :ok = Schedules.pause_recurring(utc, opts)
    Calendar.put_time_zone_database(TimeZoneInfo.TimeZoneDatabase)
    :ok = Schedules.resume_recurring(id, opts)
    assert {:ok, 1} = RecurringSchedules.materialize(instance, 10)
    assert [{^cursor, "scheduled"}] = occurrences(repo, id)
    assert {:ok, %{last_error: nil}} = Schedules.get_recurring(id, opts)
  end

  test "invalid and impossible expressions fail before persistence", %{opts: opts, repo: repo} do
    for invalid <- ["0 * *", "*/0 * * * *", "0 24 * * *", "0 0 1 13 *", "0 0 * * 7-2", nil] do
      assert {:error, :invalid_cron_expression} = Continuum.schedule_cron(Flow, 1, invalid, opts)
    end

    assert {:error, :no_cron_occurrence} = Continuum.schedule_cron(Flow, 1, "0 0 31 FEB *", opts)

    assert {:error, {:invalid_time_zone, _}} =
             Continuum.schedule_cron(
               Flow,
               1,
               "0 * * * *",
               Keyword.put(opts, :time_zone, "No/Zone")
             )

    refute repo.exists?(RecurringSchedule)
  end

  defp occurrences(repo, id) do
    repo.all(
      from(s in Schedule,
        where: s.recurring_schedule_id == ^id,
        order_by: s.occurrence_at,
        select: {s.occurrence_at, s.state}
      )
    )
  end
end
