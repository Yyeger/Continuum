defmodule Continuum.Runtime.ScheduleRunner do
  @moduledoc false

  use GenServer
  require Logger

  import Ecto.Query

  alias Continuum.Activity.Policy
  alias Continuum.DurableTerm
  alias Continuum.Runtime.{Engine, Instance, Lease.Heartbeater, ScheduleClaim, SQL}
  alias Continuum.Schema.{Run, RunIngressKey}

  @default_interval_ms 1_000
  @default_batch_size 25
  @stale_claim_seconds 30

  # A schedule whose start keeps failing (an unloaded workflow version, say)
  # used to retry every 5s forever, holding a claim slot in every batch. Back
  # off on the `attempt` the claim already increments, and give up loudly.
  @retry_policy [backoff: :exponential, base_ms: 5_000, jitter_ms: 2_000, max_backoff_ms: 300_000]
  @max_attempts 12

  def start_link(opts \\ []) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    GenServer.start_link(__MODULE__, opts, name: instance.schedule_runner)
  end

  @doc false
  @spec dispatch_once(keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def dispatch_once(opts \\ []) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    batch_size = Keyword.get(opts, :batch_size, @default_batch_size)

    # Reserve before touching the database. Individual engine reservations
    # don't cover the interval between a batch claim and each engine start.
    if Process.whereis(instance.heartbeater) do
      case Heartbeater.reserve_claim(instance, :schedule_batch) do
        {:ok, reservation} -> dispatch_reserved(instance, batch_size, reservation)
        {:error, :not_ready} -> {:ok, 0}
      end
    else
      dispatch_batch(instance, batch_size, nil)
    end
  end

  defp dispatch_reserved(instance, batch_size, reservation) do
    dispatch_batch(instance, batch_size, reservation)
  catch
    kind, reason ->
      # A failed handoff must not allow a concurrent drain to report success.
      Heartbeater.cancel_claim(instance, reservation, :abandoned)
      :erlang.raise(kind, reason, __STACKTRACE__)
  else
    result ->
      outcome = if match?({:ok, _}, result), do: :finished, else: :abandoned
      Heartbeater.cancel_claim(instance, reservation, outcome)
      result
  end

  defp dispatch_batch(instance, batch_size, reservation) do
    with {:ok, _count} <- Continuum.RecurringSchedules.materialize(instance, batch_size),
         {:ok, schedules} <- claim(instance, batch_size) do
      Enum.each(schedules, &start_schedule(instance, &1, reservation))
      {:ok, length(schedules)}
    end
  end

  @impl true
  def init(opts) do
    opts = Continuum.Config.validate_component!(:schedule_runner, opts)

    state = %{
      instance: Instance.lookup(Keyword.get(opts, :instance, Continuum)),
      interval_ms: Keyword.get(opts, :interval_ms, @default_interval_ms),
      batch_size: Keyword.get(opts, :batch_size, @default_batch_size)
    }

    schedule_poll(0)
    {:ok, state}
  end

  @impl true
  def handle_info(:poll, state) do
    case dispatch_once(instance: state.instance, batch_size: state.batch_size) do
      {:ok, _count} -> :ok
      {:error, reason} -> Logger.warning("Continuum schedule dispatch failed: #{inspect(reason)}")
    end

    schedule_poll(state.interval_ms)
    {:noreply, state}
  end

  defp claim(instance, batch_size) when is_integer(batch_size) and batch_size > 0 do
    case SQL.dialect(instance.repo) do
      :postgres -> claim_postgres(instance, batch_size)
      :sqlite -> claim_sqlite(instance, batch_size)
    end
  end

  defp claim(_instance, batch_size), do: {:error, {:invalid_batch_size, batch_size}}

  # One UPDATE statement runs atomically under SQLite's single writer, so the
  # candidate subquery needs no row locks.
  defp claim_sqlite(instance, batch_size) do
    now = SQL.utc_now()
    stale_before = SQL.add_utc(now, -@stale_claim_seconds, :second)

    sql = """
    UPDATE continuum_schedules
    SET state = 'starting',
        attempt = attempt + 1,
        claimed_at = ?1
    WHERE id IN (
      SELECT id
      FROM continuum_schedules
      WHERE scheduled_at <= ?1
        AND (state = 'scheduled' OR (state = 'starting' AND claimed_at < ?2))
      ORDER BY scheduled_at, id
      LIMIT ?3
    )
    RETURNING id, run_id, workflow, version_hash, input, namespace,
              attributes, trace_context, attempt
    """

    params = [
      SQL.timestamp(instance.repo, now),
      SQL.timestamp(instance.repo, stale_before),
      min(batch_size, 1_000)
    ]

    case instance.repo.query(sql, params) do
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, &claim_fields/1)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp claim_postgres(instance, batch_size) do
    sql = """
    WITH candidates AS (
      SELECT id
      FROM continuum_schedules
      WHERE scheduled_at <= clock_timestamp()
        AND (
          state = 'scheduled'
          OR (state = 'starting' AND claimed_at < now() - make_interval(secs => $1))
        )
      ORDER BY scheduled_at, id
      FOR UPDATE SKIP LOCKED
      LIMIT $2
    )
    UPDATE continuum_schedules AS schedule
    SET state = 'starting',
        attempt = schedule.attempt + 1,
        claimed_at = clock_timestamp()
    FROM candidates
    WHERE schedule.id = candidates.id
    RETURNING schedule.id::text, schedule.run_id::text, schedule.workflow,
              schedule.version_hash, schedule.input, schedule.namespace,
              schedule.attributes, schedule.trace_context, schedule.attempt
    """

    case instance.repo.query(sql, [@stale_claim_seconds, min(batch_size, 1_000)]) do
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, &claim_fields/1)}
      {:error, reason} -> {:error, reason}
    end
  end

  # Keep payloads opaque until each claim has its own error boundary.
  defp claim_fields([
         id,
         run_id,
         workflow,
         version_hash,
         input,
         namespace,
         attributes,
         trace_context,
         attempt
       ]) do
    %{
      id: id,
      run_id: run_id,
      workflow: workflow,
      version_hash: version_hash,
      input: input,
      namespace: namespace,
      attributes: attributes || %{},
      trace_context: trace_context,
      attempt: attempt
    }
  end

  defp start_schedule(instance, schedule, reservation) do
    notify(instance, schedule, :claimed)

    case try_start(instance, schedule, reservation) do
      :started -> notify(instance, schedule, :started)
      :stale -> :ok
      :ok -> recover_started(instance, schedule)
      {:error, :not_ready} -> release_unstarted(instance, schedule)
      {:collision, reason} -> give_up(instance, schedule, inspect(reason))
      {:error, reason} -> retry_later(instance, schedule, reason)
    end
  end

  defp try_start(instance, schedule, reservation) do
    # A drain may have started before this row reached the head of the batch.
    # Hand it back before decoding or version lookup can spend a retry.
    if is_nil(reservation) or Heartbeater.claim_ready?(instance, reservation) do
      existing_start(instance.repo, schedule) || start_new(instance, schedule)
    else
      {:error, :not_ready}
    end
  rescue
    error -> {:error, error}
  end

  # Older runners could commit a start before marking its schedule. Lock
  # the claim while deciding whether to recover the start or hand it back.
  # Conflicts stay available to a ready runner without spending an attempt.
  defp release_unstarted(instance, schedule) do
    repo = instance.repo
    claim = ScheduleClaim.owned(schedule)
    owner = SQL.for_update(select(claim, [s], s.id), repo)

    {:ok, recovered?} =
      SQL.transaction(repo, fn ->
        if repo.one(owner), do: handoff(repo, schedule, claim)
      end)

    if recovered?, do: notify(instance, schedule, :started)
  end

  defp handoff(repo, schedule, claim) do
    if existing_start(repo, schedule) == :ok do
      ScheduleClaim.mark_started(repo, schedule, :handoff)
    else
      repo.update_all(claim, set: [state: "scheduled", claimed_at: nil], inc: [attempt: -1])

      false
    end
  end

  # Read the root and its reservation in one view. The scoped key alone
  # proves a start only after archival or pruning removed the root. When
  # the run survives we can and must check its version and input too.
  defp existing_start(repo, schedule) do
    key = occurrence_key(schedule)

    query =
      from(s in ScheduleClaim.owned(schedule),
        left_join: r in Run,
        on: r.id == s.run_id,
        left_join: k in RunIngressKey,
        on: k.workflow == s.workflow and k.namespace == s.namespace and k.idempotency_key == ^key,
        select:
          {k.run_id,
           struct(r, [:id, :idempotency_key, :workflow, :version_hash, :namespace, :input])}
      )

    case repo.one(query) do
      nil ->
        :stale

      {id, _} when not is_nil(id) and id != schedule.run_id ->
        {:collision, :idempotency_key_collision}

      {nil, nil} ->
        nil

      {_, nil} ->
        :ok

      {_, %{idempotency_key: ^key} = root}
      when root.workflow == schedule.workflow and root.version_hash == schedule.version_hash and
             root.namespace == schedule.namespace ->
        compare_inputs(root.input, schedule.input)

      _ ->
        {:collision, :run_id_collision}
    end
  end

  # Equivalent maps may have different ETF encodings across nodes.
  defp compare_inputs(input, input), do: :ok

  defp compare_inputs(input, expected) do
    with {:ok, value} <- DurableTerm.decode(input),
         {:ok, other} <- DurableTerm.decode(expected) do
      if value === other, do: :ok, else: {:collision, :run_id_collision}
    end
  end

  defp start_new(instance, schedule) do
    with {:ok, input} <- DurableTerm.decode(schedule.input),
         {:ok, %{entrypoint: entrypoint}} <-
           Continuum.VersionRegistry.resolve(schedule.workflow, schedule.version_hash, instance) do
      opts = [
        instance: instance,
        journal: Continuum.Runtime.Journal.for_repo(instance.repo),
        run_id: schedule.run_id,
        schedule_claim: {schedule.id, schedule.attempt},
        namespace: schedule.namespace,
        attributes: decode_attributes(schedule.attributes),
        trace_context: schedule.trace_context,
        idempotency_key: occurrence_key(schedule)
      ]

      case Engine.start_run(entrypoint, input, opts) do
        {:ok, _run_id} ->
          :started

        {:error, :not_ready} = draining ->
          draining

        {:error, reason} ->
          existing_start(instance.repo, schedule) || start_error(schedule, reason)
      end
    end
  end

  # A committed ingress reservation outlives a pruned run. A local process
  # collision, in contrast, returns a pid and may precede the run insert.
  defp start_error(%{run_id: id}, {:already_started, id}) when is_binary(id), do: :ok

  defp start_error(_schedule, {:already_started, id}) when is_binary(id),
    do: {:collision, :idempotency_key_collision}

  defp start_error(_schedule, :already_exists), do: {:collision, :run_id_collision}

  defp start_error(_schedule, reason), do: {:error, reason}

  defp occurrence_key(schedule), do: "schedule:#{schedule.id}"

  # SQLite returns the JSON attributes column as text.
  defp decode_attributes(attrs) when is_binary(attrs), do: Jason.decode!(attrs)
  defp decode_attributes(attrs), do: attrs

  # Recover runs committed by older runners before their schedule update.
  defp recover_started(instance, schedule) do
    if ScheduleClaim.mark_started(instance.repo, schedule),
      do: notify(instance, schedule, :started)
  end

  defp notify(instance, schedule, event, measurements \\ %{}, extra \\ %{}) do
    metadata = %{
      instance: instance.name,
      schedule_id: schedule.id,
      run_id: schedule.run_id,
      attempt: schedule.attempt
    }

    :telemetry.execute([:continuum, :schedule, event], measurements, Map.merge(metadata, extra))
  end

  # A stale claim can also mean the loaded workflow's metadata changed.
  # The conditional updates ignore lost attempts but bound retries for owned ones.
  defp retry_later(instance, schedule, reason) do
    error = inspect(reason, limit: 20, printable_limit: 2_000)

    if schedule.attempt >= @max_attempts do
      give_up(instance, schedule, error)
    else
      backoff_ms = Policy.backoff_ms(@retry_policy, schedule.attempt)

      changes = [
        state: "scheduled",
        scheduled_at: SQL.add_utc(SQL.now(instance.repo), backoff_ms, :millisecond),
        last_error: error
      ]

      case instance.repo.update_all(ScheduleClaim.owned(schedule), set: changes) do
        {1, _} -> notify(instance, schedule, :retried, %{backoff_ms: backoff_ms}, %{error: error})
        {0, _} -> :ok
      end
    end
  end

  defp give_up(instance, schedule, error) do
    changes = [state: "failed", last_error: error]

    case instance.repo.update_all(ScheduleClaim.owned(schedule), set: changes) do
      {1, _} ->
        Logger.error(
          "Continuum schedule #{schedule.id} failed to start after " <>
            "#{schedule.attempt} attempts: #{error}"
        )

        notify(instance, schedule, :failed, %{}, %{error: error})

      {0, _} ->
        :ok
    end
  end

  defp schedule_poll(delay), do: Process.send_after(self(), :poll, delay)
end
