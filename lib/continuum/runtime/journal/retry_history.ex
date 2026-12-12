defmodule Continuum.Runtime.Journal.RetryHistory do
  @moduledoc false

  import Ecto.Query

  alias Continuum.{ChildRef, DurableTerm, Snapshot}
  alias Continuum.Runtime.{Journal.Postgres, SQL}
  alias Continuum.Schema.{Event, Run}

  @child_events ~w(child_started child_completed child_failed child_cancelled)

  # Preview and execution must validate the same replay prefix. The executing
  # transaction also holds the parent lock used by pruning and archival.
  def validate(repo, run, task, lock? \\ false) do
    failure_seq = task.seq + 1

    with :ok <- failure_at_tail(repo, run.id, failure_seq, lock?),
         {:ok, snapshot} <- snapshot(repo, run),
         {:ok, prefix} <- retry_prefix(snapshot, task.seq),
         :ok <- complete_suffix(repo, run.id, prefix, failure_seq),
         {:ok, children} <- child_history(repo, run.id, prefix, failure_seq),
         {:ok, children} <- add_inherited_children(run, children),
         :ok <- check_children(repo, run.id, children) do
      {:ok, if(prefix != snapshot, do: prefix)}
    end
  end

  # A second await can be a new command after a manually retried activity.
  # The first await's outcome remains authoritative if pruning removed the
  # entire child chain. Never suspend waiting for a row that no longer exists.
  def recorded_outcome(repo, parent, child_id, seq) do
    with {:ok, snapshot} <- snapshot(repo, parent),
         {:ok, children} <- child_history(repo, parent.id, snapshot, seq - 1) do
      case Map.get(children, child_id) do
        absent when absent in [nil, :started] -> {:error, :missing_child_history}
        outcome -> {:ok, outcome}
      end
    end
  end

  defp failure_at_tail(repo, run_id, seq, lock?) do
    query =
      from(e in Event,
        where: e.run_id == ^run_id and e.seq == ^seq,
        select: e.event_type
      )

    terminal = repo.one(if lock?, do: SQL.for_update(query, repo), else: query)
    later? = repo.exists?(from(e in Event, where: e.run_id == ^run_id and e.seq > ^seq))

    if terminal == "activity_failed" and not later?,
      do: :ok,
      else: {:error, :failure_not_replay_tail}
  end

  defp snapshot(repo, run) do
    case Postgres.latest_snapshot(run.id, repo) do
      nil ->
        {:ok, nil}

      snapshot when snapshot.version_hash != run.version_hash ->
        {:ok, nil}

      snapshot ->
        if snapshot.run_id == run.id and Snapshot.contiguous?(snapshot),
          do: {:ok, snapshot},
          else: {:error, :incomplete_retry_history}
    end
  end

  # A snapshot that compacted the failure cannot replay a successor attempt.
  # Drop only the final activity step (possibly an entire retry chain), so
  # expiry of raw prefix events does not also discard the child's history.
  defp retry_prefix(nil, _seq), do: {:ok, nil}
  defp retry_prefix(%{through_seq: last} = prefix, seq) when last < seq, do: {:ok, prefix}

  defp retry_prefix(%{steps_by_seq: steps, through_seq: last} = snapshot, seq) do
    case Enum.max_by(steps, &elem(&1, 0)) do
      {start, %{effect_type: :activity}} when last == seq + 1 and start <= seq ->
        prefix =
          if start > 0 do
            %{snapshot | through_seq: start - 1, steps_by_seq: Map.delete(steps, start)}
          end

        {:ok, prefix}

      _ ->
        {:error, :incomplete_retry_history}
    end
  end

  defp complete_suffix(repo, run_id, snapshot, last) do
    first = if snapshot, do: snapshot.through_seq + 1, else: 0

    {count, unique} =
      repo.one(
        from(e in Event,
          where: e.run_id == ^run_id and e.seq >= ^first and e.seq <= ^last,
          select: {count(e.seq), count(e.seq, :distinct)}
        )
      )

    if count == unique and count == last - first + 1,
      do: :ok,
      else: {:error, :incomplete_retry_history}
  end

  defp child_history(repo, run_id, snapshot, last) do
    first = if snapshot, do: snapshot.through_seq + 1, else: 0
    steps = if snapshot, do: snapshot.steps_by_seq, else: %{}

    with {:ok, children} <- Enum.reduce_while(Enum.sort(steps), {:ok, %{}}, &step/2) do
      from(e in Event,
        where: e.run_id == ^run_id and e.seq >= ^first and e.seq <= ^last,
        where: e.event_type in @child_events,
        order_by: e.seq,
        select: {e.event_type, e.payload}
      )
      |> repo.all()
      |> Enum.reduce_while({:ok, children}, &event/2)
    end
  end

  defp step({_seq, %{effect_type: :start_child, result: id}}, {:ok, children}),
    do: track(children, id, :started)

  defp step(
         {_seq, %{effect_type: :await_child, shape: id, result: result} = step},
         {:ok, children}
       ) do
    # Legacy snapshots kept only the observable return value. Do not infer
    # failure from an error tuple: it can also be a successful child result.
    case {Map.get(step, "child_status", :completed), result} do
      {:completed, value} -> track(children, id, {:completed, value})
      {:failed, {:error, reason}} -> track(children, id, {:failed, reason})
      {:cancelled, {:error, :child_cancelled}} -> track(children, id, {:cancelled})
      _ -> {:halt, {:error, :invalid_child_history}}
    end
  end

  defp step({_seq, %{effect_type: type}}, _acc) when type in [:start_child, :await_child],
    do: {:halt, {:error, :invalid_child_history}}

  defp step(_step, acc), do: {:cont, acc}

  defp event({type, payload}, {:ok, children}) do
    case {type, DurableTerm.decode(payload)} do
      {"child_started", {:ok, %{child_run_id: id}}} ->
        track(children, id, :started)

      {"child_completed", {:ok, %{child_run_id: id, result: value}}} ->
        track(children, id, {:completed, value})

      {"child_failed", {:ok, %{child_run_id: id, error: reason}}} ->
        track(children, id, {:failed, reason})

      {"child_cancelled", {:ok, %{child_run_id: id}}} ->
        track(children, id, {:cancelled})

      _ ->
        {:halt, {:error, :invalid_child_history}}
    end
  end

  defp track(children, id, status) when is_binary(id),
    do: {:cont, {:ok, Map.put(children, id, status)}}

  defp track(_, _, _), do: {:halt, {:error, :invalid_child_history}}

  # A continuation has no local start event for a ChildRef passed in its
  # input. The predecessor may already be archived. A recorded await in
  # this run still takes precedence over an inherited reference.
  defp add_inherited_children(%{continued_from_run_id: nil}, children), do: {:ok, children}

  defp add_inherited_children(run, children) do
    case DurableTerm.decode(run.input) do
      {:ok, input} -> {:ok, collect_refs(input, children)}
      {:error, _} -> {:error, :incomplete_retry_history}
    end
  end

  defp collect_refs(%ChildRef{child_run_id: id}, children),
    do: Map.put_new(children, id, :started)

  defp collect_refs([head | tail], children), do: collect_refs(tail, collect_refs(head, children))

  defp collect_refs(term, children) when is_tuple(term),
    do: Enum.reduce(Tuple.to_list(term), children, &collect_refs/2)

  defp collect_refs(term, children) when is_map(term) do
    :maps.fold(
      fn key, value, acc -> collect_refs(value, collect_refs(key, acc)) end,
      children,
      term
    )
  end

  defp collect_refs(_, children), do: children

  defp check_children(repo, parent_id, children) do
    pending = for {id, :started} <- children, into: MapSet.new(), do: id

    if MapSet.size(pending) == 0 do
      :ok
    else
      # A surviving continuation still resolves via the original child ID.
      available =
        from(r in Run,
          where: r.parent_run_id == ^parent_id,
          select: {r.correlation_id, r.id}
        )
        |> repo.all()
        |> MapSet.new(fn {root, id} -> root || id end)

      if MapSet.subset?(pending, available), do: :ok, else: {:error, :missing_child_history}
    end
  end
end
