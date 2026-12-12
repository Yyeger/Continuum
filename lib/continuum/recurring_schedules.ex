defmodule Continuum.RecurringSchedules do
  @moduledoc """
  UTC interval and calendar schedule definitions, separate from their one-shot occurrences.

  Definitions pin a workflow version and input. The existing schedule runner
  atomically advances each definition's cursor while inserting uniquely named
  occurrences. Each occurrence then uses the ordinary one-shot retry path and
  stable run ID. No additional runtime process is required.
  """

  import Ecto.Query
  alias Continuum.{DurableTerm, Page, Runtime.Instance, Runtime.SQL}
  alias Continuum.RecurringSchedules.Cron
  alias Continuum.Runtime.NamespacePrecondition
  alias Continuum.Schema.{RecurringSchedule, Run, RunIngressKey, Schedule}

  @doc """
  Creates an interval definition and returns its ID.

  `every_ms` must be at least 1,000. `:starts_at` is an optional UTC DateTime;
  its default is one interval from now. Intervals measure elapsed milliseconds
  and have no DST rules. Use `Continuum.schedule_cron/4` for calendar schedules.

  Required options:

    * `overlap: :allow | :skip` — allow simultaneous occurrences, or record
      an overlap skip while an earlier occurrence is queued/starting or has
      any active run in its continuation chain.
    * `missed: :catch_up | :skip` — generate overdue times oldest-first, or
      coalesce overdue times into the most recent due time and advance beyond
      now. Coalescing does not create rows for the older omitted times.

  `:max_catch_up` (1–100, default 10) bounds occurrences per definition per
  poll; the runner's batch size also bounds the total across definitions.
  Overlap skips count against this budget. Pausing retains the cursor; resume
  applies the same missed policy. Existing occurrences continue while paused.

  Also accepts `:instance`, `:id`, `:namespace`, `:attributes`, and
  `:trace_context`. A duplicate definition ID returns a changeset error;
  use the existing definition ID for inspection or pause/resume.
  """
  @spec create(module(), term(), pos_integer(), keyword()) :: {:ok, binary()} | {:error, term()}
  def create(workflow, input, every_ms, opts \\ []) do
    if is_integer(every_ms) and every_ms >= 1_000 do
      create_definition(workflow, input, {:interval, every_ms}, opts)
    else
      {:error, :invalid_interval}
    end
  end

  @doc false
  def cron(workflow, input, expression, opts) do
    create_definition(workflow, input, {:cron, expression}, opts)
  end

  defp create_definition(workflow, input, rule, opts) do
    with {:ok, instance} <- repo_instance(opts),
         {:ok, settings} <- settings(rule, opts),
         :ok <- DurableTerm.validate(input, :schedule_input),
         {:ok, metadata} <- Continuum.VersionRegistry.ensure_registered(workflow, instance),
         {:ok, attributes} <- attributes(Keyword.get(opts, :attributes, %{})) do
      id =
        SQL.normalize_id(
          instance.repo,
          Keyword.get_lazy(opts, :id, &Ecto.UUID.generate/0),
          RecurringSchedule
        )

      changeset =
        %RecurringSchedule{}
        |> Ecto.Changeset.change(
          Map.merge(settings, %{
            id: id,
            workflow: metadata.workflow_string,
            version_hash: metadata.version_hash,
            input: :erlang.term_to_binary(input),
            attributes: attributes,
            trace_context: Keyword.get(opts, :trace_context),
            inserted_at: DateTime.utc_now(),
            state: "active"
          })
        )
        |> Ecto.Changeset.unique_constraint(:id, name: :continuum_recurring_schedules_pkey)
        |> Ecto.Changeset.unique_constraint(:id, name: :continuum_recurring_schedules_id_index)

      case instance.repo.insert(changeset) do
        {:ok, row} -> {:ok, row.id}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  @doc "Loads a definition, including its next occurrence cursor and recorded policies."
  def get(id, opts \\ []) do
    with {:ok, instance} <- repo_instance(opts),
         {:ok, query} <- NamespacePrecondition.scope(RecurringSchedule, opts) do
      case instance.repo.get(query, SQL.normalize_id(instance.repo, id, RecurringSchedule)) do
        nil -> {:error, :not_found}
        row -> {:ok, decode(row)}
      end
    end
  end

  @doc "Lists definitions with `:limit` (1–100), `:cursor`, and optional `:namespace`."
  def list(opts \\ []) do
    with {:ok, instance} <- repo_instance(opts),
         {:ok, query} <- NamespacePrecondition.scope(RecurringSchedule, opts) do
      page(instance.repo, query, opts, &decode/1)
    end
  end

  @doc false
  def set_state(id, state, opts) when state in [:active, :paused] do
    with {:ok, instance} <- repo_instance(opts),
         {:ok, query} <- NamespacePrecondition.scope(RecurringSchedule, opts) do
      id = SQL.normalize_id(instance.repo, id, RecurringSchedule)

      case instance.repo.update_all(where(query, [s], s.id == ^id),
             set: [state: Atom.to_string(state)]
           ) do
        {1, _} -> :ok
        {0, _} -> {:error, :not_found}
      end
    end
  end

  @doc "Lists occurrences with `:limit` (1–100) and `:cursor`; each row includes its stable run ID."
  def occurrences(id, opts \\ []) do
    with {:ok, instance} <- repo_instance(opts),
         {:ok, query} <- NamespacePrecondition.scope(Schedule, opts) do
      id = SQL.normalize_id(instance.repo, id, RecurringSchedule)

      page(
        instance.repo,
        where(query, [s], s.recurring_schedule_id == ^id),
        opts,
        fn row -> row |> Map.from_struct() |> Map.drop([:__meta__, :input, :trace_context]) end
      )
    end
  end

  @doc false
  def materialize(%Instance{repo: nil}, _budget), do: {:error, :repo_not_configured}

  def materialize(instance, budget) when is_integer(budget) and budget > 0 do
    budget = min(budget, 1_000)

    SQL.transaction(instance.repo, fn ->
      now = SQL.now(instance.repo)

      definitions =
        instance.repo.all(
          SQL.for_update_skip_locked(
            from(s in RecurringSchedule,
              where: s.state == "active" and s.next_occurrence_at <= ^now,
              order_by: [asc: s.next_occurrence_at, asc: s.id],
              limit: ^budget
            ),
            instance.repo
          )
        )

      Enum.reduce_while(definitions, 0, fn definition, used ->
        count = materialize_definition(instance.repo, definition, now, budget - used)
        total = used + count
        if total >= budget, do: {:halt, total}, else: {:cont, total}
      end)
    end)
  end

  def materialize(_instance, budget), do: {:error, {:invalid_batch_size, budget}}

  defp materialize_definition(repo, definition, now, budget) do
    query = from(s in RecurringSchedule, where: s.id == ^definition.id)

    case due_slots(definition, now, budget) do
      {:ok, slots, next} ->
        Enum.each(slots, fn at ->
          skipped? = definition.overlap_policy == "skip" and outstanding?(repo, definition.id)
          insert_occurrence(repo, definition, at, now, skipped?)
        end)

        repo.update_all(query, set: [next_occurrence_at: next, last_error: nil])
        length(slots)

      {:error, reason} ->
        # A node missing timezone data must leave the cursor intact and allow
        # healthy schedules to proceed. Resume after restoring the database.
        repo.update_all(query, set: [state: "paused", last_error: inspect(reason)])
        0
    end
  end

  defp due_slots(%{cron_expression: expression} = definition, now, budget)
       when is_binary(expression), do: Cron.due(definition, now, budget)

  defp due_slots(definition, now, budget) do
    due_count =
      div(DateTime.diff(now, definition.next_occurrence_at, :millisecond), definition.every_ms) +
        1

    {first, count} =
      if definition.missed_policy == "skip" do
        {SQL.add_utc(
           definition.next_occurrence_at,
           (due_count - 1) * definition.every_ms,
           :millisecond
         ), 1}
      else
        {definition.next_occurrence_at, min(due_count, min(budget, definition.max_catch_up))}
      end

    slots =
      for index <- 0..(count - 1),
          do: SQL.add_utc(first, index * definition.every_ms, :millisecond)

    {:ok, slots, SQL.add_utc(first, count * definition.every_ms, :millisecond)}
  end

  @doc false
  def insert_occurrence(repo, definition, at, now, skipped?) do
    occurrence = %{
      id: Ecto.UUID.generate(),
      run_id: Ecto.UUID.generate(),
      recurring_schedule_id: definition.id,
      occurrence_at: at,
      workflow: definition.workflow,
      version_hash: definition.version_hash,
      input: definition.input,
      namespace: definition.namespace,
      attributes: definition.attributes,
      trace_context: definition.trace_context,
      scheduled_at: at,
      inserted_at: now,
      attempt: 0,
      state: if(skipped?, do: "skipped", else: "scheduled"),
      last_error: if(skipped?, do: "overlap policy skipped this occurrence", else: nil)
    }

    repo.insert_all(Schedule, [occurrence],
      on_conflict: :nothing,
      conflict_target: [:recurring_schedule_id, :occurrence_at]
    )
  end

  @doc false
  def outstanding?(repo, id) do
    # A failed or cancelled occurrence never owned an unrelated run with
    # the same UUID. For started work the scoped ingress key identifies the
    # original start, even after archival removes the root of a live chain.
    active_chain =
      from(r in Run,
        join: k in RunIngressKey,
        on:
          k.run_id == r.correlation_id and k.namespace == r.namespace and k.workflow == r.workflow,
        left_join: root in Run,
        on: root.id == r.correlation_id,
        where: r.correlation_id == parent_as(:occurrence).run_id,
        where: r.namespace == parent_as(:occurrence).namespace,
        where: r.workflow == parent_as(:occurrence).workflow,
        where: r.state in ["running", "suspended"],
        where:
          k.idempotency_key ==
            fragment("'schedule:' || CAST(? AS TEXT)", parent_as(:occurrence).id),
        where: is_nil(root.id) or root.idempotency_key == k.idempotency_key
      )

    repo.exists?(
      from(s in Schedule,
        as: :occurrence,
        where: s.recurring_schedule_id == ^id,
        where:
          s.state in ["scheduled", "starting"] or
            (s.state == "started" and exists(subquery(active_chain)))
      )
    )
  end

  defp settings(rule, opts) do
    overlap = Keyword.get(opts, :overlap)
    missed = Keyword.get(opts, :missed)
    max_catch_up = Keyword.get(opts, :max_catch_up, 10)
    namespace = Keyword.get(opts, :namespace, "default")

    cond do
      overlap not in [:allow, :skip] ->
        {:error, :invalid_overlap_policy}

      missed not in [:skip, :catch_up] ->
        {:error, :invalid_missed_policy}

      not is_integer(max_catch_up) or max_catch_up not in 1..100 ->
        {:error, :invalid_max_catch_up}

      not is_binary(namespace) or namespace == "" ->
        {:error, :invalid_namespace}

      true ->
        with {:ok, timing} <- timing(rule, opts) do
          {:ok,
           Map.merge(timing, %{
             overlap_policy: Atom.to_string(overlap),
             missed_policy: Atom.to_string(missed),
             max_catch_up: max_catch_up,
             namespace: namespace
           })}
        end
    end
  end

  defp timing({:interval, every_ms}, opts) do
    default = fn -> SQL.add_utc(DateTime.utc_now(), every_ms, :millisecond) end

    with {:ok, at} <- start_at(opts, default) do
      {:ok, %{every_ms: every_ms, next_occurrence_at: at}}
    end
  end

  defp timing({:cron, expression}, opts) do
    zone = Keyword.get(opts, :time_zone, "Etc/UTC")

    with {:ok, at} <- start_at(opts, &DateTime.utc_now/0),
         {:ok, first} <- Cron.first(expression, zone, at) do
      # Existing schemas require a positive interval. Store the resolution
      # for compatibility and expose every_ms only for interval definitions.
      {:ok,
       %{
         every_ms: 60_000,
         cron_expression: expression,
         time_zone: zone,
         next_occurrence_at: first
       }}
    end
  end

  defp start_at(opts, default) do
    case Keyword.get_lazy(opts, :starts_at, default) do
      %DateTime{time_zone: "Etc/UTC", utc_offset: 0, std_offset: 0} = at -> {:ok, SQL.usec(at)}
      _ -> {:error, :utc_start_required}
    end
  end

  defp attributes(value) when is_map(value) do
    with {:ok, encoded} <- Jason.encode(value), do: Jason.decode(encoded)
  end

  defp attributes(_), do: {:error, :invalid_attributes}

  defp decode(row) do
    definition =
      row
      |> Map.from_struct()
      |> Map.delete(:__meta__)
      |> Map.put(:every_ms, if(is_nil(row.cron_expression), do: row.every_ms))

    case DurableTerm.decode(row.input) do
      {:ok, input} -> %{definition | input: input}
      {:error, error} -> Map.merge(definition, %{input: nil, input_error: error.kind})
    end
  end

  defp page(repo, query, opts, decode) do
    limit = Keyword.get(opts, :limit, 50)

    if not is_integer(limit) or limit not in 1..100,
      do: raise(ArgumentError, "limit must be 1–100")

    # A cursor is the exact ID returned by the preceding page, even if the
    # row no longer exists when the next page is loaded.
    cursor = if SQL.sqlite?(repo), do: opts[:cursor], else: SQL.normalize_id(repo, opts[:cursor])
    query = if cursor, do: where(query, [s], s.id > ^cursor), else: query
    rows = repo.all(from(s in query, order_by: [asc: s.id], limit: ^(limit + 1)))
    entries = Enum.take(rows, limit)
    cursor = if length(rows) > limit, do: List.last(entries).id, else: nil
    {:ok, %Page{entries: Enum.map(entries, decode), per_page: limit, next_cursor: cursor}}
  end

  defp repo_instance(opts) do
    Continuum.Runtime.Context.reject_read_only!(:recurring_schedule)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    if instance.repo, do: {:ok, instance}, else: {:error, :repo_not_configured}
  end
end
