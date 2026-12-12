defmodule Continuum.Runtime.Snapshotter do
  @moduledoc false

  use GenServer
  require Logger

  alias Continuum.{Runtime.Instance, Snapshot, Telemetry}

  @default_max_size_bytes 1_000_000

  # The per-run event counter is an optimisation, not state anything depends
  # on: losing one costs a deferred snapshot, nothing more. It is bounded with
  # a two-generation cache rather than a termination hook because every path
  # that is *not* "a snapshot was taken" used to keep its entry forever —
  # including `threshold == :infinity`, and including every run that completes
  # below its threshold, which is most of them. A hook on the terminal paths
  # would still miss runs lost to a node crash or finished on another node.
  @tracked_runs 10_000

  def start_link(opts \\ []) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    GenServer.start_link(__MODULE__, opts, name: instance.snapshotter)
  end

  @doc false
  def maybe_snapshot(instance_or_name, run_id, lease_token \\ nil, journal \\ nil) do
    instance = Instance.lookup(instance_or_name)

    case Process.whereis(instance.snapshotter) do
      nil ->
        :ok

      pid ->
        message = {:maybe_snapshot, run_id, lease_token, journal}

        case Application.get_env(:continuum, :snapshotter_dispatch, :async) do
          :sync -> GenServer.call(pid, message)
          :async -> GenServer.cast(pid, message)
        end
    end
  end

  @doc false
  def snapshot_once(instance_or_name, run_id, opts \\ []) do
    instance = Instance.lookup(instance_or_name)
    config = config(opts, instance)
    take_snapshot(instance, run_id, Keyword.get(opts, :lease_token), config)
  end

  @impl true
  def init(opts) do
    opts = Continuum.Config.validate_component!(:snapshotter, opts)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

    {:ok,
     %{
       instance: instance,
       config: config(opts, instance),
       run_counts: %{},
       previous_run_counts: %{}
     }}
  end

  @impl true
  def handle_cast({:maybe_snapshot, run_id, lease_token, journal}, state) do
    {:noreply, handle_maybe_snapshot(state, run_id, lease_token, journal)}
  end

  @impl true
  def handle_call({:maybe_snapshot, run_id, lease_token, journal}, _from, state) do
    {:reply, :ok, handle_maybe_snapshot(state, run_id, lease_token, journal)}
  end

  defp handle_maybe_snapshot(state, run_id, lease_token, journal) do
    # The journal adapter that wrote the run's events identifies itself; the
    # snapshot must land in the same journal regardless of the instance-level
    # default (an InMemory-default instance can still own durable runs started
    # with `journal: Postgres`).
    config = if journal, do: %{state.config | journal: journal}, else: state.config

    maybe_take_counted_snapshot(state, run_id, lease_token, config)
  end

  defp maybe_take_counted_snapshot(state, run_id, lease_token, config) do
    if config.threshold == :infinity and
         not Continuum.VersionRegistry.any_snapshot_threshold?(state.instance) do
      state
    else
      {entry, state} = tracked_entry(state, run_id, config)

      case entry.threshold do
        :infinity ->
          state

        threshold ->
          count = entry.count + 1

          if count >= threshold do
            take_snapshot(state.instance, run_id, lease_token, config)
            forget(state, run_id)
          else
            track(state, run_id, %{entry | count: count})
          end
      end
    end
  end

  defp tracked_entry(state, run_id, config) do
    case Map.get(state.run_counts, run_id) do
      %{} = entry ->
        {entry, state}

      nil ->
        case Map.get(state.previous_run_counts, run_id) do
          # Promote from the previous generation rather than re-reading the
          # run's threshold: the count is still meaningful.
          %{} = entry ->
            {entry, track(state, run_id, entry)}

          nil ->
            entry = %{threshold: threshold_for_new_run(state.instance, run_id, config), count: 0}
            {entry, track(state, run_id, entry)}
        end
    end
  end

  # Two generations, rotated when the live one fills: bounded at 2x
  # `@tracked_runs` entries, O(1) per write, and no stale keys to reconcile.
  # An evicted run simply starts counting again.
  defp track(state, run_id, entry) do
    run_counts = Map.put(state.run_counts, run_id, entry)

    if map_size(run_counts) >= @tracked_runs do
      %{state | run_counts: %{}, previous_run_counts: run_counts}
    else
      %{state | run_counts: run_counts}
    end
  end

  defp forget(state, run_id) do
    %{
      state
      | run_counts: Map.delete(state.run_counts, run_id),
        previous_run_counts: Map.delete(state.previous_run_counts, run_id)
    }
  end

  defp threshold_for_new_run(instance, run_id, config) do
    if Continuum.VersionRegistry.any_snapshot_threshold?(instance) do
      case snapshot_source(config.journal, instance, run_id) do
        %{workflow: workflow, version_hash: version_hash} ->
          Continuum.VersionRegistry.snapshot_threshold(instance, workflow, version_hash) ||
            config.threshold

        _ ->
          :infinity
      end
    else
      config.threshold
    end
  end

  defp snapshot_source(journal, instance, run_id) do
    if Code.ensure_loaded?(journal) and function_exported?(journal, :snapshot_source, 2) do
      journal.snapshot_source(instance, run_id)
    else
      journal.get_run(instance, run_id)
    end
  end

  defp take_snapshot(instance, run_id, lease_token, config) do
    run = snapshot_source(config.journal, instance, run_id)
    threshold = threshold_for_run(run, config)

    with %{version_hash: version_hash} <- run,
         true <- threshold != :infinity,
         {base_snapshot, events} <-
           load_snapshot_window(config.journal, instance, run_id, lease_token),
         {base_snapshot, events} <-
           discard_incompatible_base(
             config.journal,
             instance,
             run_id,
             version_hash,
             base_snapshot,
             events
           ),
         true <- length(events) >= threshold,
         {:ok, snapshot} <- Snapshot.compact(run_id, version_hash, events, base: base_snapshot),
         :ok <- persist_snapshot(config.journal, instance, snapshot, run, config) do
      Telemetry.execute(
        [:continuum, :snapshot, :taken],
        %{
          event_count: map_size(snapshot.steps_by_seq),
          size_bytes: Snapshot.encoded_size(snapshot)
        },
        %{
          instance: instance.name,
          run_id: run_id,
          through_seq: snapshot.through_seq,
          format_version: Snapshot.format_version(),
          compacted_prefix_length: map_size(snapshot.steps_by_seq)
        }
      )
    else
      nil ->
        :ok

      false ->
        :ok

      {:skip, _reason} ->
        :ok

      {:error, reason} ->
        Logger.warning("Continuum snapshot skipped for #{run_id}: #{inspect(reason)}")

        Telemetry.execute([:continuum, :snapshot, :skipped], %{}, %{
          instance: instance.name,
          run_id: run_id,
          reason: reason
        })

        :ok
    end
  rescue
    error ->
      Logger.warning("Continuum snapshot skipped for #{run_id}: #{Exception.message(error)}")

      Telemetry.execute([:continuum, :snapshot, :skipped], %{}, %{
        instance: instance.name,
        run_id: run_id,
        reason: error
      })

      :ok
  catch
    # Snapshots are best-effort. A pool/connection exit must not take the
    # Snapshotter down with it.
    :exit, reason ->
      Logger.warning("Continuum snapshot skipped for #{run_id}: #{inspect(reason)}")

      Telemetry.execute([:continuum, :snapshot, :skipped], %{}, %{
        instance: instance.name,
        run_id: run_id,
        reason: reason
      })

      :ok
  end

  defp load_snapshot_window(journal, instance, run_id, lease_token) do
    journal.load_with_snapshot(instance, run_id, lease_token)
  end

  defp discard_incompatible_base(journal, instance, run_id, _version_hash, nil, events) do
    {nil, events_for_full_history(journal, instance, run_id, events)}
  end

  defp discard_incompatible_base(_journal, _instance, _run_id, version_hash, base, events)
       when base.version_hash == version_hash do
    {base, events}
  end

  defp discard_incompatible_base(journal, instance, run_id, _version_hash, _base, _events) do
    # Re-read full history on a mismatch. The durable journal revalidates
    # the candidate against the source before storing it.
    {nil, journal.load(instance, run_id)}
  end

  defp events_for_full_history(_journal, _instance, _run_id, events), do: events

  defp persist_snapshot(journal, instance, snapshot, source, config) do
    size = Snapshot.encoded_size(snapshot)

    cond do
      size > config.max_size_bytes ->
        {:error, {:snapshot_too_large, size, config.max_size_bytes}}

      function_exported?(journal, :snapshot_source, 2) ->
        journal.take_snapshot!(instance, snapshot, source)

      true ->
        journal.take_snapshot!(instance, snapshot)
    end
  end

  defp config(opts, instance) do
    %{
      instance: instance,
      threshold:
        opts
        |> Keyword.get(
          :snapshot_threshold,
          Application.get_env(:continuum, :snapshot_threshold, :infinity)
        )
        |> normalize_threshold!(),
      max_size_bytes:
        Keyword.get(
          opts,
          :snapshot_max_size_bytes,
          Application.get_env(:continuum, :snapshot_max_size_bytes, @default_max_size_bytes)
        ),
      journal: Keyword.get(opts, :journal, default_journal(instance))
    }
  end

  @doc false
  def normalize_threshold!(:infinity), do: :infinity

  def normalize_threshold!(threshold) when is_integer(threshold) and threshold > 0 do
    threshold
  end

  def normalize_threshold!(other) do
    raise ArgumentError,
          "expected :snapshot_threshold to be :infinity or a positive integer, got: #{inspect(other)}"
  end

  defp threshold_for_run(nil, _config), do: :infinity

  defp threshold_for_run(run, config) do
    workflow_snapshot_threshold(run, config) || config.threshold
  end

  defp workflow_snapshot_threshold(%{workflow: workflow, version_hash: version_hash}, config) do
    instance = Map.fetch!(config, :instance)
    Continuum.VersionRegistry.snapshot_threshold(instance, workflow, version_hash)
  end

  # One source of truth for journal resolution (post-2.2 audit fix): named
  # instances pin their journal at construction, the default instance follows
  # config — deriving it from repo presence here could disagree with the rest
  # of the runtime.
  defp default_journal(instance), do: Continuum.Runtime.Instance.journal(instance)
end
