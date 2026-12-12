defmodule Continuum.Runtime.Dispatcher do
  @moduledoc """
  Polls Postgres for runnable workflow runs and starts local engines.

  The dispatcher claims work with `SELECT ... FOR UPDATE SKIP LOCKED` inside a
  transaction, assigns a fresh fencing token, and then resumes an engine with
  that token. Multiple dispatchers can poll concurrently; locked rows are
  skipped rather than contended. On SQLite the claim runs inside an immediate
  transaction, which serializes concurrent dispatchers instead.
  """

  use GenServer
  require Logger

  alias Continuum.{
    DurableTerm,
    DurableTermError,
    Runtime.Engine,
    Runtime.Instance,
    Runtime.Journal,
    Runtime.JournalError,
    Runtime.Lease,
    Runtime.SQL,
    Telemetry
  }

  @default_interval_ms 1_000
  @default_batch_size 10
  @default_ttl_seconds 30
  @max_local_exclusions 256

  @doc false
  def start_link(opts \\ []) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    GenServer.start_link(__MODULE__, opts, name: instance.dispatcher)
  end

  @doc """
  Run one dispatch pass synchronously.
  """
  @spec dispatch_once(keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def dispatch_once(opts \\ []) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    owner = Keyword.get_lazy(opts, :owner, fn -> Lease.owner(instance.name) end)
    batch_size = Keyword.get(opts, :batch_size, @default_batch_size)
    ttl_seconds = Keyword.get(opts, :ttl_seconds, @default_ttl_seconds)

    with {:ok, claimed} <- claim(instance, owner, batch_size, ttl_seconds) do
      # PostgreSQL does not guarantee UPDATE ... RETURNING order. Honor
      # cancellations before attempting to decode any ordinary run.
      {cancellations, ready} = Enum.split_with(claimed, & &1.cancel_requested_at)
      Enum.each(cancellations, &cancel_claim(instance, &1))
      Enum.each(ready, &resume_claim(instance, &1))

      Telemetry.execute([:continuum, :dispatcher, :polled], %{count: length(claimed)}, %{
        instance: instance.name,
        owner: owner,
        batch_size: batch_size
      })

      {:ok, length(claimed)}
    end
  end

  @doc false
  def pause(instance) do
    case Process.whereis(instance.dispatcher) do
      nil -> :ok
      _pid -> GenServer.call(instance.dispatcher, :pause)
    end
  catch
    :exit, _ -> :ok
  end

  @impl true
  def init(opts) do
    opts = Continuum.Config.validate_component!(:dispatcher, opts)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    config = Continuum.Config.validate_component!(:dispatcher, dispatcher_config())

    state = %{
      instance: instance,
      enabled?:
        Keyword.get(
          opts,
          :enabled?,
          Keyword.get(config, :enabled?, dispatcher_enabled?(instance))
        ),
      interval_ms:
        Keyword.get(opts, :interval_ms, Keyword.get(config, :interval_ms, @default_interval_ms)),
      batch_size:
        Keyword.get(opts, :batch_size, Keyword.get(config, :batch_size, @default_batch_size)),
      ttl_seconds:
        Keyword.get(opts, :ttl_seconds, Keyword.get(config, :ttl_seconds, @default_ttl_seconds))
    }

    if state.enabled?, do: schedule_poll(0)
    {:ok, state}
  end

  @impl true
  def handle_call(:pause, _from, state) do
    {:reply, :ok, %{state | enabled?: false}}
  end

  @impl true
  def handle_info(:poll, %{enabled?: false} = state), do: {:noreply, state}

  def handle_info(:poll, state) do
    case dispatch_once(
           instance: state.instance,
           batch_size: state.batch_size,
           ttl_seconds: state.ttl_seconds
         ) do
      {:ok, _count} ->
        :ok

      {:error, reason} ->
        Logger.error("Continuum dispatcher poll failed: #{inspect(reason)}")
    end

    schedule_poll(state.interval_ms)
    {:noreply, state}
  end

  defp claim(instance, owner, batch_size, ttl_seconds) do
    result =
      case SQL.dialect(instance.repo) do
        :postgres -> claim_postgres(instance, owner, batch_size, ttl_seconds)
        :sqlite -> claim_sqlite(instance, owner, batch_size, ttl_seconds)
      end

    case result do
      {:ok, rows} ->
        claimed = Enum.map(rows, &decode_claim(owner, &1))

        Telemetry.execute([:continuum, :dispatcher, :claimed], %{count: length(claimed)}, %{
          instance: instance.name,
          owner: owner,
          batch_size: batch_size
        })

        {:ok, claimed}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp claim_postgres(instance, owner, batch_size, ttl_seconds) do
    {skip_local_sql, extra_params} = skip_local_engines(instance)

    sql = """
    WITH candidates AS (
      SELECT id
      FROM continuum_runs
      WHERE state IN ('running', 'suspended')
        AND (cancel_requested_at IS NOT NULL OR state = 'running'
             OR next_wakeup_at IS NULL OR next_wakeup_at <= now())
        AND (lease_owner IS NULL OR lease_expires_at < now())
        #{skip_local_sql}
      ORDER BY cancel_requested_at NULLS LAST, next_wakeup_at NULLS FIRST, started_at
      FOR UPDATE SKIP LOCKED
      LIMIT $2
    )
    UPDATE continuum_runs AS r
    SET lease_owner = $1,
        lease_token = nextval('continuum_lease_token_seq'),
        lease_acquired_at = clock_timestamp(),
        lease_heartbeat_at = clock_timestamp(),
        lease_expires_at = now() + make_interval(secs => $3)
    FROM candidates
    WHERE r.id = candidates.id
    RETURNING r.id::text, r.workflow, r.version_hash,
              CASE WHEN r.cancel_requested_at IS NULL THEN r.input END,
              r.lease_token, r.trace_context, r.cancel_requested_at, r.start_id
    """

    case instance.repo.query(sql, [owner, batch_size, ttl_seconds] ++ extra_params) do
      {:ok, %{rows: rows}} -> {:ok, rows}
      {:error, reason} -> {:error, reason}
    end
  end

  # SQLite has one writer: the immediate transaction holds it from the
  # candidate scan through the last token, so no other dispatcher can claim the
  # same rows in between. The row shape matches the PostgreSQL RETURNING list.
  defp claim_sqlite(instance, owner, batch_size, ttl_seconds) do
    repo = instance.repo
    now = SQL.utc_now()
    {skip_local_sql, extra_params} = skip_local_engines_sqlite(instance)

    sql = """
    SELECT id, workflow, version_hash,
           CASE WHEN cancel_requested_at IS NULL THEN input END, trace_context, start_id
    FROM continuum_runs
    WHERE state IN ('running', 'suspended')
      AND (cancel_requested_at IS NOT NULL OR state = 'running'
           OR next_wakeup_at IS NULL OR next_wakeup_at <= ?1)
      AND (lease_owner IS NULL OR lease_expires_at < ?1)
      #{skip_local_sql}
    ORDER BY cancel_requested_at NULLS LAST, next_wakeup_at NULLS FIRST, started_at
    LIMIT ?2
    """

    SQL.transaction(repo, fn ->
      %{rows: candidates} =
        repo.query!(sql, [SQL.timestamp(repo, now), batch_size] ++ extra_params)

      Enum.map(candidates, fn [run_id, workflow, version_hash, input, trace_context, start_id] ->
        [token, cancel_requested_at] =
          Lease.lease_sqlite_row!(repo, run_id, owner, ttl_seconds, now)

        [
          run_id,
          workflow,
          version_hash,
          input,
          token,
          trace_context,
          cancel_requested_at,
          start_id
        ]
      end)
    end)
  rescue
    error -> {:error, error}
  end

  defp skip_local_engines_sqlite(instance) do
    case Instance.local_run_ids(instance, @max_local_exclusions) do
      [] ->
        {"", []}

      :too_many ->
        {"", []}

      ids ->
        {"AND (cancel_requested_at IS NOT NULL OR (state = 'running' AND lease_owner IS NULL)
              OR id NOT IN (#{SQL.sqlite_ids_sql("?3")}))", [SQL.sqlite_json_ids(ids)]}
    end
  end

  # Runs with a live local engine should not be claimed: rotating their token
  # forces the engine to adopt the new one instead of just continuing. That is
  # handled correctly — `start_engine/2` hands the rotated token to the live
  # engine via `Engine.adopt_lease/4` — so this exclusion is an optimisation,
  # which is why it is safe to drop above the cap. A 10k-element array shipped
  # on every one-second poll costs more than the adoptions it avoids.
  # A pending cancellation can bypass this optimization once the lease
  # expires, even when a stalled engine is still registered locally.
  # A newly inserted, unleased row also needs dispatch. Any local engine
  # left over from an earlier start cannot be its owner.
  #
  # Ids go over as dumped `uuid` values rather than text, so the comparison
  # does not have to cast `id` on every candidate row.
  defp skip_local_engines(instance) do
    case Instance.local_run_ids(instance, @max_local_exclusions) do
      [] ->
        {"", []}

      :too_many ->
        {"", []}

      ids ->
        {"AND (cancel_requested_at IS NOT NULL OR (state = 'running' AND lease_owner IS NULL)
              OR NOT (id = ANY($4::uuid[])))", [Enum.map(ids, &Ecto.UUID.dump!/1)]}
    end
  rescue
    ArgumentError -> {"", []}
  end

  defp decode_claim(owner, [
         run_id,
         workflow,
         version_hash,
         input,
         token,
         trace_context,
         cancel_requested_at,
         start_id
       ]) do
    %{
      run_id: run_id,
      start_id: start_id,
      workflow: workflow,
      version_hash: version_hash,
      input: input,
      lease_owner: owner,
      lease_token: token,
      trace_context: trace_context,
      cancel_requested_at: cancel_requested_at
    }
  end

  # The claimed token fences this write even if the run ID is reused.
  # Starting an engine would require the original module and can reload
  # historical input while restoring the trace context.
  defp cancel_claim(instance, claim) do
    journal = Journal.for_repo(instance.repo)
    :ok = journal.cancel_run!(instance, claim.run_id, claim.lease_token)

    Telemetry.execute([:continuum, :run, :cancelled], %{}, %{
      instance: instance.name,
      run_id: claim.run_id,
      workflow: claim.workflow,
      lease_token: claim.lease_token,
      trace_context: claim.trace_context
    })
  rescue
    error in JournalError ->
      # Another owner or a parent cascade may have won since the claim.
      Logger.debug(
        "Continuum cancellation skipped for #{claim.run_id}: #{Exception.message(error)}"
      )
  end

  defp resume_claim(instance, claim) do
    module = DurableTerm.module_from_binary!(claim.workflow, :workflow)
    input = decode_term(claim.input)
    start_engine(instance, Map.merge(claim, %{workflow_module: module, input: input}))
  rescue
    error in DurableTermError ->
      # One run may require code only available on a different node. Use
      # the normal unknown-version backoff and continue the rest of the batch.
      Logger.warning("Continuum dispatcher deferred #{claim.run_id}: #{Exception.message(error)}")
      defer_claim(instance, claim)
  end

  defp defer_claim(instance, claim) do
    journal = Journal.for_repo(instance.repo)
    journal.release_unknown_version!(instance, claim.run_id, claim.lease_token)
  rescue
    error in JournalError ->
      Logger.debug("Continuum dispatcher lost #{claim.run_id}: #{Exception.message(error)}")
  end

  defp start_engine(instance, claim) do
    opts = [
      instance: instance,
      journal: Journal.for_repo(instance.repo),
      start_id: claim.start_id,
      lease_owner: claim.lease_owner,
      lease_token: claim.lease_token,
      trace_context: claim.trace_context,
      cancel_requested_at: claim.cancel_requested_at,
      workflow: claim.workflow,
      version_hash: claim.version_hash
    ]

    case Engine.resume_run(claim.workflow_module, claim.input, claim.run_id, opts) do
      {:ok, _run_id} ->
        :ok

      {:error, {:already_started, pid}} ->
        # A registered engine may still belong to a pruned run. It checks
        # the claimed token's start identity before accepting ownership.
        case Engine.adopt_lease(pid, claim.run_id, claim.lease_owner, claim.lease_token,
               cancel_requested_at: claim.cancel_requested_at
             ) do
          :ok ->
            :ok

          {:error, :stale_lease} ->
            :ok

          {:error, reason} ->
            Logger.debug(
              "Continuum dispatcher lease adoption failed for #{claim.run_id}: " <>
                inspect(reason)
            )

            resume_after_failed_adoption(claim, opts)
        end

      {:error, :not_ready} ->
        release_unstarted_claim(instance, claim)

      {:error, reason} ->
        Logger.error("Continuum dispatcher failed to start #{claim.run_id}: #{inspect(reason)}")
        :error
    end
  end

  defp release_unstarted_claim(instance, claim) do
    case Lease.release(claim.run_id, claim.lease_owner, claim.lease_token, repo: instance.repo) do
      result when result in [:ok, {:error, :lost}] ->
        :ok

      {:error, reason} ->
        Logger.error(
          "Continuum dispatcher failed to release unstarted claim for #{claim.run_id}: " <>
            inspect(reason)
        )
    end
  end

  defp resume_after_failed_adoption(claim, opts) do
    case Engine.resume_run(claim.workflow_module, claim.input, claim.run_id, opts) do
      {:ok, _run_id} ->
        :ok

      {:error, {:already_started, _pid}} ->
        # A blocked process can outlive the adoption call. Return this
        # specific token so the next pass need not wait for lease expiry.
        # A delayed offer will recheck ownership before using it.
        release_unstarted_claim(Keyword.fetch!(opts, :instance), claim)

      {:error, :not_ready} ->
        release_unstarted_claim(Keyword.fetch!(opts, :instance), claim)

      {:error, reason} ->
        Logger.error(
          "Continuum dispatcher failed to resume #{claim.run_id} after lease adoption failed: " <>
            inspect(reason)
        )

        :error
    end
  end

  defp dispatcher_config do
    case Application.get_env(:continuum, :dispatcher, []) do
      false -> [enabled?: false]
      true -> [enabled?: true]
      opts when is_list(opts) -> opts
    end
  end

  defp dispatcher_enabled?(instance) do
    instance.repo != nil
  end

  defp decode_term(nil), do: nil
  defp decode_term(binary) when is_binary(binary), do: DurableTerm.decode!(binary)
  defp decode_term(other), do: other

  defp schedule_poll(interval_ms) do
    Process.send_after(self(), :poll, interval_ms)
  end
end
