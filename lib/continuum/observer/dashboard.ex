defmodule Continuum.Observer.Dashboard do
  @moduledoc false

  import Ecto.Query
  alias Continuum.Runtime.Instance
  alias Continuum.Schema.{ActivityAttempt, ActivityTask, Event, RecurringSchedule, Run, Schedule}

  # The latest journal event is a hint, not a second source of run state.
  @waits %{
    "activity_scheduled" => "Activity",
    "activity_retry_scheduled" => "Activity retry",
    "activity_batch_scheduled" => "Activity batch",
    "compensation_scheduled" => "Compensation",
    "timer_started" => "Timer",
    "signal_awaited" => "Signal",
    "child_started" => "Child workflow"
  }

  def waits(_instance, []), do: %{}

  def waits(instance, [%{namespace: namespace} | _] = runs) do
    repo = Instance.lookup(instance).repo
    ids = for %{state: :suspended, run_id: id, namespace: ^namespace} <- runs, do: id

    latest =
      from(e in Event,
        where: e.run_id == parent_as(:run).id,
        order_by: [desc: e.seq],
        limit: 1,
        select: e.event_type
      )

    from(r in Run,
      as: :run,
      where: r.namespace == ^namespace and r.id in ^ids,
      select: {r.id, subquery(latest)}
    )
    |> repo.all()
    |> Map.new(fn {id, type} -> {id, Map.get(@waits, type)} end)
  end

  def relatives(instance, run) do
    ids = Enum.reject([run.parent_run_id, run.continued_from_run_id], &is_nil/1)

    links =
      Instance.lookup(instance).repo.all(
        from(r in Run,
          where:
            r.namespace == ^run.namespace and (r.id in ^ids or r.continued_from_run_id == ^run.id),
          select: r.id
        )
      )

    [
      {"Parent", run.parent_run_id},
      {"Continued from", run.continued_from_run_id},
      {"Continues to", List.first(links -- ids)}
    ]
    |> Enum.filter(fn {_, id} -> id in links end)
  end

  # Automatic retries are attempt records, not journal commands. Associate
  # them with their scheduling sequence without changing the event order.
  def attempts(instance, %{id: run_id, namespace: namespace}, events) do
    seqs = Enum.map(events, & &1.seq)

    attempts =
      Instance.lookup(instance).repo.all(
        from(a in ActivityAttempt,
          join: r in Run,
          on: r.id == a.run_id and r.namespace == ^namespace,
          join: t in ActivityTask,
          on: t.id == a.task_id,
          where: a.run_id == ^run_id and t.run_id == ^run_id and t.seq in ^seqs,
          order_by: [asc: a.recorded_at, asc: a.id],
          limit: 500,
          select: %{seq: t.seq, attempt: a.attempt, outcome: a.outcome, at: a.recorded_at}
        )
      )

    Enum.group_by(attempts, & &1.seq)
  end

  def schedules(instance, namespace, cursor) do
    repo = Instance.lookup(instance).repo

    definitions =
      from(d in RecurringSchedule,
        where: d.namespace == ^namespace,
        order_by: d.id,
        limit: 21,
        select:
          map(d, [
            :id,
            :workflow,
            :state,
            :every_ms,
            :cron_expression,
            :time_zone,
            :last_error,
            :next_occurrence_at,
            :overlap_policy,
            :missed_policy
          ])
      )

    definitions = if cursor, do: where(definitions, [d], d.id > ^cursor), else: definitions
    rows = repo.all(definitions)
    {page, remaining} = Enum.split(rows, 20)

    queued =
      repo.all(
        from(s in Schedule,
          where: s.namespace == ^namespace and s.state in ["scheduled", "starting"],
          order_by: [asc: s.scheduled_at, asc: s.id],
          limit: 25,
          select:
            map(s, [:id, :state, :workflow, :scheduled_at, :attempt, :recurring_schedule_id])
        )
      )

    %{definitions: page, next: if(remaining != [], do: List.last(page).id), queued: queued}
  end
end
