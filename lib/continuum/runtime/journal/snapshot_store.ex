defmodule Continuum.Runtime.Journal.SnapshotStore do
  @moduledoc false

  import Ecto.Query

  alias Continuum.Runtime.{Journal.Postgres, SQL}
  alias Continuum.Schema.{ActivityTask, Event, Run}
  alias Continuum.Snapshot

  @identity [:id, :start_id, :workflow, :version_hash, :namespace, :started_at]

  # The most recent event is an immutable anchor even when the same UUID,
  # workflow and database transaction timestamp are reused after pruning.
  # No input, result or event payload needs to be fetched for this check.
  def source(repo, run_id) do
    repo.one(
      from(r in Run,
        left_join: e in Event,
        on: e.run_id == r.id,
        where: r.id == ^run_id,
        order_by: [desc: e.seq],
        limit: 1,
        select: %{
          id: r.id,
          start_id: r.start_id,
          workflow: r.workflow,
          version_hash: r.version_hash,
          namespace: r.namespace,
          started_at: r.started_at,
          event_seq: e.seq,
          event_at: e.inserted_at
        }
      )
    )
  end

  # Serialize with manual retry and pruning. A later retry clears a snapshot
  # inserted here; an earlier retry makes this candidate ineligible.
  def persist(repo, snapshot, source, insert) do
    SQL.transaction(repo, fn ->
      fields = [:state, :completed_at | @identity]
      query = from(r in Run, where: r.id == ^snapshot.run_id, select: map(r, ^fields))
      run = repo.one(SQL.for_update(query, repo))

      if run && run.version_hash == snapshot.version_hash &&
           Snapshot.contiguous?(snapshot) &&
           current?(repo, run, snapshot, source) &&
           not retried?(repo, snapshot) do
        insert.(%{snapshot | run_id: run.id})
      else
        {:error, :stale_snapshot}
      end
    end)
    |> case do
      {:ok, result} -> result
      {:error, reason} -> {:error, reason}
    end
  end

  # An activity failure and its manual retries form a single replay step.
  # A snapshot ending just before a retry would hide the original schedule.
  # The task remains authoritative even after a raw partition is dropped.
  defp retried?(repo, snapshot) do
    next = snapshot.through_seq + 1

    repo.exists?(
      from(e in Event,
        where: e.run_id == ^snapshot.run_id and e.seq == ^next,
        where: e.event_type == "activity_retry_scheduled"
      )
    ) or
      repo.exists?(
        from(t in ActivityTask,
          where: t.run_id == ^snapshot.run_id and t.seq == ^next,
          where: not is_nil(t.parent_task_id)
        )
      )
  end

  defp current?(repo, run, snapshot, nil), do: retained_history?(repo, run, snapshot)

  defp current?(repo, run, _snapshot, source) do
    Map.take(run, @identity) == Map.take(source, @identity) and
      not is_nil(source.event_seq) and not is_nil(source.event_at) and
      repo.exists?(
        from(e in Event,
          where: e.run_id == ^run.id and e.seq == ^source.event_seq,
          where: e.inserted_at == ^source.event_at
        )
      )
  end

  # The two-argument journal API also restores snapshots after raw event
  # partitions expire. Without the snapshotter's source token, compare the
  # retained steps themselves and refuse prefixes older than this run.
  defp retained_history?(repo, run, snapshot) do
    rows =
      repo.all(
        from(e in Event,
          where: e.run_id == ^run.id and e.seq <= ^snapshot.through_seq,
          order_by: e.seq
        )
      )

    case rows do
      [%{seq: 0} | _] ->
        matching_steps?(rows, snapshot, 0)

      [] ->
        # A restore with no raw history has no event identity to compare.
        # Require a post-completion copy when even the suffix is gone. For
        # example, two starts in one transaction can share started_at.
        terminal_copy?(run, snapshot) and
          (DateTime.compare(snapshot.taken_at, run.completed_at) != :lt or
             repo.exists?(from(e in Event, where: e.run_id == ^run.id)))

      _ ->
        terminal_copy?(run, snapshot) and matching_suffix?(rows, snapshot)
    end
  end

  defp terminal_copy?(run, snapshot) do
    run.state in ["completed", "failed", "cancelled"] and
      not is_nil(run.completed_at) and not is_nil(snapshot.taken_at) and
      DateTime.compare(snapshot.taken_at, run.started_at) != :lt
  end

  defp matching_suffix?(rows, snapshot) do
    # A partition boundary can split a scheduled/terminal pair. Compare every
    # complete step beginning in the surviving suffix.
    case Enum.drop_while(rows, &(not Map.has_key?(snapshot.steps_by_seq, &1.seq))) do
      [] -> true
      [step | _] = tail -> matching_steps?(tail, snapshot, step.seq)
    end
  end

  defp matching_steps?(rows, snapshot, first) do
    events = Enum.map(rows, &Postgres.decode_event/1)

    with true <- length(rows) == snapshot.through_seq - first + 1,
         {:ok, compacted} <- Snapshot.compact(snapshot.run_id, snapshot.version_hash, events),
         true <- compacted.through_seq == snapshot.through_seq do
      Enum.all?(compacted.steps_by_seq, fn {seq, expected} ->
        actual = Map.get(snapshot.steps_by_seq, seq)
        actual === expected or legacy_step?(actual, expected)
      end)
    else
      _ -> false
    end
  end

  defp legacy_step?(actual, expected) when is_map(actual) do
    optional = ["child_status", :input_hash, :next_input_hash]
    actual === Map.drop(expected, optional -- Map.keys(actual))
  end

  defp legacy_step?(_, _), do: false
end
