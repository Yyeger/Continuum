defmodule Continuum.Schedules do
  @moduledoc """
  Durable one-shot, UTC interval and calendar workflow scheduling.

  Schedules preallocate a stable run ID. A runner may retry across any crash
  window, but the same scheduled occurrence can create at most one run.

  Pass `:namespace` to scope inspection, listing, cancellation, pause, and
  resume to an expected namespace. A mismatched ID returns `{:error, :not_found}`
  for a single schedule or definition, and an empty page for a list. Omit
  the option for global access.
  """

  import Ecto.Query

  alias Continuum.DurableTerm
  alias Continuum.Runtime.{Instance, NamespacePrecondition, SQL}
  alias Continuum.Schema.Schedule

  @doc """
  Creates a recurring UTC interval definition. See `Continuum.RecurringSchedules.create/4`
  for overlap, missed-occurrence, and catch-up policies.
  """
  def every(workflow, input, every_ms, opts \\ []),
    do: Continuum.RecurringSchedules.create(workflow, input, every_ms, opts)

  @doc """
  Creates a calendar definition using a five-field cron expression (minute,
  hour, day of month, month, day of week). The first matching instant at or
  after `:starts_at` (UTC, default now) becomes the initial cursor.

  The `:time_zone` defaults to `"Etc/UTC"`. Configure an IANA-compatible
  `Calendar.TimeZoneDatabase` on all nodes to use other zones. Nonexistent
  local times are omitted and repeated times run at the first instant only.
  Stored UTC occurrences and the cursor stay fixed after timezone data changes.
  The same `:overlap`, `:missed` and `:max_catch_up` options as `every/4` apply.
  """
  @doc since: "0.11.0"
  @spec cron(module(), term(), String.t(), keyword()) :: {:ok, binary()} | {:error, term()}
  def cron(workflow, input, expression, opts \\ []),
    do: Continuum.RecurringSchedules.cron(workflow, input, expression, opts)

  @doc """
  Lists recurring definitions using bounded keyset pagination. Each definition
  with unreadable input has `:input` set to `nil` and an `:input_error` field.
  """
  def list_recurring(opts \\ []), do: Continuum.RecurringSchedules.list(opts)

  @doc """
  Loads one recurring definition. Unreadable input is reported as `:input_error`
  with `:input` set to `nil`.
  """
  def get_recurring(id, opts \\ []), do: Continuum.RecurringSchedules.get(id, opts)

  @doc "Pauses future occurrence generation; existing occurrences keep their current state."
  def pause_recurring(id, opts \\ []),
    do: Continuum.RecurringSchedules.set_state(id, :paused, opts)

  @doc "Resumes generation using the definition's recorded missed-occurrence policy."
  def resume_recurring(id, opts \\ []),
    do: Continuum.RecurringSchedules.set_state(id, :active, opts)

  @doc "Lists a definition's occurrences, including overlap skips, using bounded pagination."
  def list_occurrences(id, opts \\ []), do: Continuum.RecurringSchedules.occurrences(id, opts)

  @doc """
  Previews or queues historical occurrences for a recurring definition.

  The inclusive UTC range may cover up to 100 slots and must end
  before the stored next occurrence and no later than now. The current
  interval grid or cron rule with current timezone data, pinned workflow,
  input, namespace and overlap policy apply.
  Ranges can predate definition creation. Explicit backfills work while paused.

  Returns `{:ok, %{mode: :preview | :executed, entries: entries}}`, oldest
  first. Each entry contains `:occurrence_at` and a status of `:scheduled`,
  `:skipped` (overlap), or `:existing` (any previously recorded slot).
  Preview is the default. Pass `execute: true` to commit the whole batch.
  Accepts `:instance` and `:namespace`. Backfills preserve the live cursor.
  """
  @doc since: "0.9.3"
  @spec backfill(binary(), DateTime.t(), DateTime.t(), keyword()) ::
          {:ok, map()} | {:error, term()}
  def backfill(id, from_at, until_at, opts \\ []),
    do: Continuum.RecurringSchedules.Backfill.run(id, from_at, until_at, opts)

  @doc "Creates a durable one-shot schedule."
  @spec schedule_at(module(), term(), DateTime.t(), keyword()) ::
          {:ok, binary()} | {:error, term()}
  def schedule_at(workflow, input, scheduled_at, opts \\ [])

  def schedule_at(workflow, input, %DateTime{} = scheduled_at, opts) do
    Continuum.Runtime.Context.reject_read_only!(:schedule_at)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

    with {:ok, repo} <- fetch_repo(instance),
         :ok <- DurableTerm.validate(input, :schedule_input),
         {:ok, metadata} <- Continuum.VersionRegistry.ensure_registered(workflow, instance),
         {:ok, attributes} <- normalize_attributes(Keyword.get(opts, :attributes, %{})) do
      schedule_id =
        SQL.normalize_id(repo, Keyword.get_lazy(opts, :id, &Ecto.UUID.generate/0), Schedule)

      run_id = SQL.normalize_id(repo, Keyword.get_lazy(opts, :run_id, &Ecto.UUID.generate/0))
      now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

      changeset =
        %Schedule{}
        |> Ecto.Changeset.change(%{
          id: schedule_id,
          run_id: run_id,
          workflow: metadata.workflow_string,
          version_hash: metadata.version_hash,
          input: :erlang.term_to_binary(input),
          namespace: normalize_namespace(Keyword.get(opts, :namespace, "default")),
          attributes: attributes,
          trace_context: Keyword.get(opts, :trace_context),
          scheduled_at: SQL.usec(scheduled_at),
          state: "scheduled",
          attempt: 0,
          inserted_at: now
        })
        |> Ecto.Changeset.unique_constraint(:id, name: :continuum_schedules_pkey)
        |> Ecto.Changeset.unique_constraint(:id, name: :continuum_schedules_id_index)

      case repo.insert(changeset) do
        {:ok, _schedule} -> {:ok, schedule_id}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  def schedule_at(_workflow, _input, scheduled_at, _opts),
    do: {:error, {:invalid_scheduled_at, scheduled_at}}

  @doc "Cancels a schedule that has not begun starting its run."
  @spec cancel(binary(), keyword()) :: :ok | {:error, :not_found | :already_started | term()}
  def cancel(schedule_id, opts \\ []) do
    Continuum.Runtime.Context.reject_read_only!(:cancel_schedule)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

    with {:ok, repo} <- fetch_repo(instance),
         schedule_id = SQL.normalize_id(repo, schedule_id, Schedule),
         {:ok, query} <-
           NamespacePrecondition.scope(from(s in Schedule, where: s.id == ^schedule_id), opts) do
      {count, _} =
        repo.update_all(where(query, [s], s.state == "scheduled"), set: [state: "cancelled"])

      cond do
        count == 1 -> :ok
        repo.exists?(query) -> {:error, :already_started}
        true -> {:error, :not_found}
      end
    end
  end

  @doc """
  Loads a schedule for operational inspection. If the stored input cannot be
  decoded, the result includes `:input_error` and sets `:input` to `nil`.
  """
  @spec get(binary(), keyword()) :: {:ok, map()} | {:error, :not_found | term()}
  def get(schedule_id, opts \\ []) do
    Continuum.Runtime.Context.reject_read_only!(:get_schedule)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

    with {:ok, repo} <- fetch_repo(instance),
         {:ok, query} <- NamespacePrecondition.scope(Schedule, opts) do
      case repo.get(query, SQL.normalize_id(repo, schedule_id, Schedule)) do
        nil -> {:error, :not_found}
        schedule -> {:ok, decode(schedule)}
      end
    end
  end

  defp decode(schedule) do
    %{
      id: schedule.id,
      run_id: schedule.run_id,
      recurring_schedule_id: schedule.recurring_schedule_id,
      occurrence_at: schedule.occurrence_at,
      workflow: schedule.workflow,
      version_hash: schedule.version_hash,
      namespace: schedule.namespace,
      attributes: schedule.attributes,
      scheduled_at: schedule.scheduled_at,
      state: decode_state(schedule.state),
      attempt: schedule.attempt,
      started_at: schedule.started_at,
      last_error: schedule.last_error
    }
    |> with_input(DurableTerm.decode(schedule.input))
  end

  defp with_input(schedule, {:ok, input}), do: Map.put(schedule, :input, input)

  defp with_input(schedule, {:error, error}),
    do: Map.merge(schedule, %{input: nil, input_error: error.kind})

  defp decode_state("skipped"), do: :skipped
  defp decode_state(state), do: Continuum.DurableTerm.atom_from_binary!(state, :schedule_state)

  defp normalize_namespace(namespace) when is_binary(namespace) and byte_size(namespace) > 0,
    do: namespace

  defp normalize_namespace(value),
    do:
      raise(
        ArgumentError,
        "schedule namespace must be a non-empty binary, got: #{inspect(value)}"
      )

  defp normalize_attributes(attributes) when is_map(attributes) do
    with {:ok, json} <- Jason.encode(attributes), {:ok, decoded} <- Jason.decode(json) do
      {:ok, decoded}
    else
      {:error, reason} -> {:error, {:invalid_attributes, reason}}
    end
  end

  defp normalize_attributes(value), do: {:error, {:invalid_attributes, value}}

  defp fetch_repo(%Instance{repo: nil}), do: {:error, :repo_not_configured}
  defp fetch_repo(%Instance{repo: repo}), do: {:ok, repo}
end
