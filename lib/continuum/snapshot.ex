defmodule Continuum.Snapshot do
  @moduledoc """
  Compacted history prefix for long-running workflows.

  A snapshot does not capture a BEAM continuation. Workflow code still runs
  from the top; the snapshot only replaces an old prefix of raw journal events
  with compacted steps that validate the requested effect and return the
  previously journaled result.
  """

  @format_version 1
  @envelope_tag :continuum_snapshot

  defstruct [
    :run_id,
    :through_seq,
    :version_hash,
    :taken_at,
    steps_by_seq: %{}
  ]

  @type step :: %{
          effect_type: atom(),
          command_id: term(),
          shape: term(),
          result: term(),
          advance_by: pos_integer()
        }

  @type t :: %__MODULE__{
          run_id: binary(),
          through_seq: non_neg_integer(),
          version_hash: binary(),
          steps_by_seq: %{non_neg_integer() => step()},
          taken_at: DateTime.t()
        }

  @doc "Encode a snapshot for storage."
  @spec encode(t()) :: binary()
  def encode(%__MODULE__{} = snapshot) do
    :erlang.term_to_binary({@envelope_tag, @format_version, snapshot})
  end

  @doc "Decode a stored snapshot payload."
  @spec decode(binary()) :: t()
  def decode(binary) when is_binary(binary) do
    case Continuum.DurableTerm.decode!(binary) do
      {@envelope_tag, @format_version, %__MODULE__{} = snapshot} ->
        snapshot

      {@envelope_tag, version, _payload} ->
        raise ArgumentError,
              "snapshot format version #{inspect(version)} is not supported by this release"

      %__MODULE__{} = snapshot ->
        snapshot

      other ->
        raise ArgumentError, "invalid Continuum snapshot payload: #{inspect(other)}"
    end
  end

  @doc "Current snapshot payload format version."
  @spec format_version() :: pos_integer()
  def format_version, do: @format_version

  @doc "Return the encoded size in bytes."
  @spec encoded_size(t()) :: non_neg_integer()
  def encoded_size(%__MODULE__{} = snapshot), do: byte_size(encode(snapshot))

  # A snapshot step can cover a pair, an entire batch or an activity retry
  # chain. Verify the covered range without expanding it into raw events.
  @doc false
  @spec contiguous?(t()) :: boolean()
  def contiguous?(%__MODULE__{through_seq: last, steps_by_seq: steps})
      when is_integer(last) and last >= 0 and is_map(steps) do
    covers_prefix?(steps, 0, last + 1, map_size(steps))
  end

  def contiguous?(_), do: false

  defp covers_prefix?(_steps, cursor, stop, 0), do: cursor == stop

  defp covers_prefix?(steps, cursor, stop, remaining) do
    case Map.get(steps, cursor) do
      %{advance_by: size} = step when is_integer(size) and size > 0 ->
        has_result?(step) and covers_prefix?(steps, cursor + size, stop, remaining - 1)

      _ ->
        false
    end
  end

  defp has_result?(%{effect_type: :activity_batch} = step), do: Map.has_key?(step, :results)
  defp has_result?(step), do: Map.has_key?(step, :result)

  @doc """
  Compact a contiguous event list into snapshot steps.

  Pass `:base` to extend an existing compatible snapshot. If the event list
  ends with a pending scheduled/awaited event, the compacted snapshot stops at
  the last complete step instead of covering the incomplete tail.
  """
  @spec compact(binary(), binary(), [map()], keyword()) ::
          {:ok, t()} | {:skip, term()} | {:error, term()}
  def compact(run_id, version_hash, events, opts \\ []) do
    base = Keyword.get(opts, :base)
    steps = if base, do: base.steps_by_seq || %{}, else: %{}

    events
    |> Enum.sort_by(&event_seq/1)
    |> compact_events(steps, nil)
    |> case do
      {:ok, _steps, nil} ->
        {:skip, :no_complete_steps}

      {:ok, steps, through_seq} ->
        {:ok,
         %__MODULE__{
           run_id: run_id,
           through_seq: through_seq,
           version_hash: version_hash,
           steps_by_seq: steps,
           taken_at: DateTime.utc_now() |> DateTime.truncate(:microsecond)
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp compact_events([], steps, through_seq), do: {:ok, steps, through_seq}

  defp compact_events([event | rest], steps, through_seq) do
    case step_from(event, rest) do
      {:ok, step, advance_by} ->
        consumed = Enum.take(rest, advance_by - 1)
        last_event = List.last(consumed) || event

        rest
        |> Enum.drop(advance_by - 1)
        |> compact_events(Map.put(steps, event.seq, step), last_event.seq)

      {:incomplete, _reason} ->
        {:ok, steps, through_seq}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp step_from(%{seq: nil} = event, _rest), do: {:error, {:missing_seq, event.type}}

  defp step_from(%{type: :side_effect, kind: kind, payload: payload} = event, _rest) do
    one_step(event, :side_effect, kind, payload)
  end

  defp step_from(%{type: :activity_map_started, shape: shape} = event, _rest) do
    one_step(event, :activity_map, shape, :ok)
  end

  # The shape has to agree with `Effect.effect_shape/1`: a `log/2` event carries
  # no metadata key and keeps the two-element shape, so snapshots taken before
  # `log/3` existed still match.
  defp step_from(%{type: :workflow_log, level: level, message: message} = event, _rest) do
    case Map.get(event, :metadata, []) do
      [] -> one_step(event, :workflow_log, {level, message}, :ok)
      metadata -> one_step(event, :workflow_log, {level, message, metadata}, :ok)
    end
  end

  defp step_from(%{type: :activity_completed, mfa: mfa, payload: payload} = event, _rest) do
    one_step(event, :activity, activity_shape(mfa), payload)
  end

  defp step_from(%{type: :activity_failed, mfa: mfa, error: error} = event, _rest) do
    one_step(event, :activity, activity_shape(mfa), {:error, error})
  end

  defp step_from(%{type: :signal_received, name: name, payload: payload} = event, _rest)
       when not is_list(name) do
    one_step(event, :await_signal, name, payload)
  end

  defp step_from(%{type: :timer_fired} = event, _rest) do
    one_step(event, :timer, :timer, :ok)
  end

  defp step_from(%{type: :patched, patch_name: patch_name, value: value} = event, _rest) do
    one_step(event, :patched, patch_name, value)
  end

  defp step_from(
         %{type: :compensation_completed, target_activity_id: tid, result: result} = event,
         _rest
       ) do
    one_step(event, :compensation, tid, {:ok, result})
  end

  defp step_from(
         %{type: :compensation_failed, target_activity_id: tid, error: error} = event,
         _rest
       ) do
    one_step(event, :compensation, tid, {:error, error})
  end

  # Both steps carry the journaled input hash so snapshot replay can validate
  # the commanded input exactly like event replay does. Steps compacted before
  # the hash was captured simply omit the key and skip that check.
  defp step_from(
         %{type: :child_started, workflow: workflow, child_run_id: child_run_id} = event,
         _rest
       ) do
    event
    |> one_step(:start_child, workflow, child_run_id)
    |> put_step_field(:input_hash, Map.get(event, :input_hash))
  end

  defp step_from(%{type: :run_continued_as_new, next_run_id: next_run_id} = event, _rest) do
    event
    |> one_step(:continue_as_new, :continue_as_new, next_run_id)
    |> put_step_field(:next_input_hash, Map.get(event, :next_input_hash))
  end

  defp step_from(
         %{type: :child_completed, child_run_id: child_run_id, result: result} = event,
         _rest
       ) do
    event
    |> one_step(:await_child, child_run_id, result)
    |> put_step_field("child_status", :completed)
  end

  defp step_from(%{type: :child_failed, child_run_id: child_run_id, error: error} = event, _rest) do
    event
    |> one_step(:await_child, child_run_id, {:error, error})
    |> put_step_field("child_status", :failed)
  end

  defp step_from(%{type: :child_cancelled, child_run_id: child_run_id} = event, _rest) do
    event
    |> one_step(:await_child, child_run_id, {:error, :child_cancelled})
    |> put_step_field("child_status", :cancelled)
  end

  defp step_from(%{type: :compensation_scheduled, target_activity_id: tid} = event, rest) do
    with {:ok, next} <- next_event(event, rest),
         :ok <- not_parallel_compensation_batch?(next),
         :ok <- same_command?(event, next) do
      case next.type do
        :compensation_completed ->
          paired_step(event, next, :compensation, tid, {:ok, next.result})

        :compensation_failed ->
          paired_step(event, next, :compensation, tid, {:error, next.error})

        other ->
          {:error, {:compensation_winner_mismatch, event.seq, other}}
      end
    end
  end

  defp step_from(%{type: :activity_scheduled} = event, rest) do
    activity_step(event, event, rest, 1)
  end

  # A batch compacts to ONE step covering all 2N of its events. Reusing
  # `:activity_scheduled` for batch members would send the pair matcher into
  # `activity_step/4`, whose first guard is `same_command?/2` against the next
  # event — which for a batch is the *next member's* schedule, with a different
  # command id. That returns `{:error, {:command_id_mismatch, _}}`, and
  # `compact_events/3` propagates errors, so snapshots for the run would
  # silently stop advancing forever: one warning per attempt, on exactly the
  # long-running workflows snapshots exist for.
  defp step_from(%{type: :activity_batch_scheduled} = event, rest) do
    {schedules, after_schedules} = batch_schedules(event, rest)

    with :ok <- contiguous_events?([event | schedules]),
         {:ok, terminals} <- batch_terminals(after_schedules, length(schedules) + 1),
         {:ok, results} <- batch_results([event | schedules], terminals) do
      {:ok,
       %{
         effect_type: :activity_batch,
         command_id: event.command_id,
         command_ids: Enum.map([event | schedules], & &1.command_id),
         shape: Enum.map([event | schedules], &activity_shape(&1.mfa)),
         input_hashes: Enum.map([event | schedules], &Map.fetch!(&1, :input_hash)),
         results: results,
         advance_by: 2 * (length(schedules) + 1)
       }, 2 * (length(schedules) + 1)}
    end
  end

  defp step_from(%{type: :signal_awaited} = event, rest) do
    with {:ok, next} <- next_event(event, rest),
         :ok <- same_command?(event, next) do
      cond do
        next.type == :signal_received and
            Continuum.Runtime.SignalWait.matches?(event.name, next.name) ->
          result = Continuum.Runtime.SignalWait.result(event.name, next.name, next.payload)
          paired_step(event, next, :await_signal, event.name, result)

        next.type == :timer_fired and not is_nil(Map.get(event, :timeout_timer_id)) and
            event.timeout_timer_id == Map.get(next, :timer_id) ->
          paired_step(event, next, :await_signal, event.name, :timeout)

        true ->
          {:error, {:signal_winner_mismatch, event.seq, next.type}}
      end
    end
  end

  defp step_from(%{type: :timer_started} = event, rest) do
    with {:ok, next} <- next_event(event, rest),
         :ok <- same_command?(event, next) do
      if next.type == :timer_fired and Map.get(next, :timer_id) == Map.get(event, :timer_id) do
        paired_step(event, next, :timer, :timer, :ok)
      else
        {:error, {:timer_winner_mismatch, event.seq, next.type}}
      end
    end
  end

  defp step_from(%{type: type, seq: seq}, _rest), do: {:error, {:unsupported_event, type, seq}}

  defp activity_step(root, previous, rest, consumed) do
    with {:ok, next} <- next_event(previous, rest),
         :ok <- same_command?(root, next),
         :ok <- same_activity?(root, next) do
      case next.type do
        :activity_completed ->
          activity_chain_step(root, next.payload, consumed + 1)

        :activity_failed ->
          case Enum.drop(rest, 1) do
            [%{type: :activity_retry_scheduled} = retry | tail] ->
              with :ok <- same_command?(root, retry),
                   :ok <- same_activity?(root, retry) do
                activity_step(root, retry, tail, consumed + 2)
              end

            _ ->
              activity_chain_step(root, {:error, next.error}, consumed + 1)
          end

        other ->
          {:error, {:activity_winner_mismatch, root.seq, other}}
      end
    end
  end

  defp activity_chain_step(event, result, advance_by) do
    with {:ok, command_id} <- command_id(event) do
      {:ok,
       %{
         effect_type: :activity,
         command_id: command_id,
         shape: activity_shape(event.mfa),
         result: result,
         advance_by: advance_by
       }, advance_by}
    end
  end

  # Only one batch can be in flight at a time — the run suspends until every
  # member is terminal — so a contiguous run of schedule events is exactly one
  # batch.
  defp batch_schedules(_event, rest) do
    Enum.split_while(rest, &(&1.type == :activity_batch_scheduled))
  end

  defp contiguous_events?(events) do
    events
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.reduce_while(:ok, fn [a, b], :ok ->
      if b.seq == a.seq + 1,
        do: {:cont, :ok},
        else: {:halt, {:error, {:non_contiguous_pair, a.seq, b.seq}}}
    end)
  end

  defp batch_terminals(events, count) do
    terminals = Enum.take(events, count)

    cond do
      length(terminals) < count ->
        {:incomplete, {:activity_batch, count, length(terminals)}}

      Enum.all?(terminals, &(&1.type in [:activity_completed, :activity_failed])) ->
        {:ok, terminals}

      true ->
        {:error, {:activity_batch_winner_mismatch, hd(events).seq}}
    end
  end

  defp batch_results(schedules, terminals) do
    expected = MapSet.new(schedules, & &1.command_id)

    Enum.reduce_while(terminals, {:ok, %{}}, fn terminal, {:ok, results} ->
      command_id = Map.get(terminal, :command_id)

      cond do
        not MapSet.member?(expected, command_id) ->
          {:halt, {:error, {:activity_batch_command_mismatch, terminal.seq}}}

        Map.has_key?(results, command_id) ->
          {:halt, {:error, {:activity_batch_duplicate_terminal, terminal.seq}}}

        true ->
          {:cont, {:ok, Map.put(results, command_id, terminal_result(terminal))}}
      end
    end)
  end

  defp terminal_result(%{type: :activity_completed, payload: payload}), do: payload
  defp terminal_result(%{type: :activity_failed, error: error}), do: {:error, error}

  defp not_parallel_compensation_batch?(%{type: :compensation_scheduled}),
    do: {:incomplete, :parallel_compensation_batch}

  defp not_parallel_compensation_batch?(_next), do: :ok

  defp next_event(event, []) do
    {:incomplete, {event.type, event.seq}}
  end

  defp next_event(event, [next | _rest]) do
    if next.seq == event.seq + 1 do
      {:ok, next}
    else
      {:error, {:non_contiguous_pair, event.seq, next.seq}}
    end
  end

  defp paired_step(event, _next, effect_type, shape, result) do
    with {:ok, command_id} <- command_id(event) do
      {:ok,
       %{
         effect_type: effect_type,
         command_id: command_id,
         shape: shape,
         result: result,
         advance_by: 2
       }, 2}
    end
  end

  defp one_step(event, effect_type, shape, result) do
    with {:ok, command_id} <- command_id(event) do
      {:ok,
       %{
         effect_type: effect_type,
         command_id: command_id,
         shape: shape,
         result: result,
         advance_by: 1
       }, 1}
    end
  end

  defp put_step_field({:ok, step, advance_by}, _key, nil), do: {:ok, step, advance_by}

  defp put_step_field({:ok, step, advance_by}, key, value) do
    {:ok, Map.put(step, key, value), advance_by}
  end

  defp put_step_field(other, _key, _value), do: other

  defp same_activity?(%{mfa: {mod, fun, _}}, %{mfa: {mod, fun, _}}), do: :ok
  defp same_activity?(%{seq: seq}, _next), do: {:error, {:activity_mfa_mismatch, seq}}

  defp same_command?(event, next) do
    case {Map.get(event, :command_id), Map.get(next, :command_id)} do
      {nil, _} -> {:error, {:missing_command_id, event.seq}}
      {_, nil} -> {:error, {:missing_command_id, next.seq}}
      {command_id, command_id} -> :ok
      _ -> {:error, {:command_id_mismatch, event.seq}}
    end
  end

  defp command_id(%{command_id: nil, seq: seq}), do: {:error, {:missing_command_id, seq}}
  defp command_id(%{command_id: command_id}), do: {:ok, command_id}
  defp command_id(%{seq: seq}), do: {:error, {:missing_command_id, seq}}

  defp activity_shape({mod, fun, args}), do: {mod, fun, length(args || [])}

  defp event_seq(%{seq: nil}), do: -1
  defp event_seq(%{seq: seq}), do: seq
end
