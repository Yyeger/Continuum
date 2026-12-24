defmodule Continuum.Runtime.Effect do
  @moduledoc """
  The bridge between workflow code and the engine.

  Every effect (activity, await_signal, timer, side_effect) is dispatched
  through `run/2`. The function consults the journal at the current cursor:

    * If the next event matches the effect being requested, the recorded
      result is returned immediately. This is **replay**.

    * If the cursor has reached the end of the journal, this is the **live
      tail**. We append a `*_scheduled` event, schedule the work, then
      `throw {:continuum_suspend, reason}` to unwind back to the engine.

    * If the next event does not match the effect being requested, we
      raise `Continuum.ReplayDriftError`.

  `run/2` accepts either an effect tuple or a 0-arity producer function for
  deterministic primitives (`Continuum.now/0`, `Continuum.uuid4/0`, etc.).
  """

  alias Continuum.{Runtime.Context, Runtime.SignalWait, Runtime.SQL, Telemetry}
  import Continuum.Runtime.Journal, only: [is_durable_journal: 1]
  require Logger

  @type effect ::
          {:activity, {module(), atom(), list()}, keyword()}
          | {:await_signal, atom(), keyword()}
          | {:await_any, [atom()], keyword()}
          | {:timer, pos_integer()}
          | {:workflow_log, Logger.level(), binary(), keyword()}
          | {:side_effect, atom()}

  @suspend_token :continuum_suspend

  @doc "Token thrown when a workflow needs to suspend pending external work."
  def suspend_token, do: @suspend_token

  # Every engine control throw is recorded in the Context first. If user code
  # swallows the throw (a `catch` arm around an effect) and execution
  # continues, the next effect entry — or the engine, on a normal return —
  # sees the flag and raises `Continuum.SuspendLeakError` before another
  # journal write can land at a duplicated position.
  defp suspend!(reason) do
    mark_control_throw(reason)
    throw({@suspend_token, reason})
  end

  # Read-only replay never computes a live tail. Every `live_*` entry point
  # below refuses first, because refusing at the journal would be too late: the
  # in-memory activity path runs the real MFA *before* it appends, and the
  # Postgres await path consumes a pending signal row *inside* the same
  # transaction that reads it. `Continuum.Runtime.Journal.ReadOnly` still
  # raises on every callback as the backstop for a path added later that skips
  # one of these clauses.
  defp refuse_live!(ctx, effect) do
    suspend!({:history_exhausted, %{cursor: ctx.cursor, effect: effect}})
  end

  defp continue_throw!(next_run_id) do
    mark_control_throw({:continued_as_new, next_run_id})
    throw({:continuum_continued_as_new, next_run_id})
  end

  defp mark_control_throw(reason) do
    case Context.get() do
      nil -> :ok
      ctx -> Context.put(%{ctx | suspending: reason})
    end
  end

  defp fetch_context!(effect) do
    case Context.get() do
      nil ->
        raise_not_in_workflow(effect)

      %{suspending: nil} = ctx ->
        ctx

      ctx ->
        raise Continuum.SuspendLeakError,
          run_id: ctx.run_id,
          reason: ctx.suspending,
          effect: effect
    end
  end

  @doc """
  Dispatch an effect.

  Two arity-2 forms:

    * `run({:side_effect, kind}, producer)` — for deterministic primitives.
      The producer (a 0-arity function) is invoked exactly once on first
      execution; its return value is journaled. On replay, the journaled
      value is returned without invoking the producer.

    * `run(effect, {:command, command_base})` — for workflow DSL effects.
      The command base is expanded from the AST call site and becomes part
      of the journaled command identity.

    * `run(effect, line)` — compatibility form for journaled effects
      (`:activity`, `:await_signal`, `:timer`). Live execution suspends the
      workflow process via `throw {:continuum_suspend, _}`.
  """
  @spec run(
          effect(),
          (-> term()) | pos_integer() | {:command, term()} | {:command, term(), (-> term())}
        ) ::
          term()
  def run({:side_effect, _kind} = effect, producer) when is_function(producer, 0) do
    advance(effect, producer, fn ctx -> side_effect_command_base(ctx, effect, producer) end)
  end

  def run({:side_effect, _kind} = effect, {:command, command_base, producer})
      when is_function(producer, 0) do
    advance(effect, producer, fn _ctx -> command_base end)
  end

  def run(effect, line) when is_integer(line) do
    advance(effect, fn -> compute_live(effect) end, fn ctx ->
      line_command_base(ctx, effect, line)
    end)
  end

  def run({:activity, _mfa, opts} = effect, {:command, command_base}) when is_list(opts) do
    ctx = fetch_context!(effect)
    {ctx, command_id} = assign_command_id(ctx, command_base)
    Context.put(ctx)

    raw =
      case snapshot_step(ctx, ctx.cursor) do
        {:ok, step} ->
          replay_snapshot_step!(ctx, step, effect, command_id)

        :none ->
          case history_event(ctx, ctx.cursor) do
            :compacted_gap ->
              raise Continuum.ReplayDriftError,
                run_id: ctx.run_id,
                cursor: ctx.cursor,
                expected: :snapshot_step,
                actual: effect

            nil ->
              live_tail!(ctx, effect, fn -> compute_live(effect) end, command_id)

            event ->
              replay_event!(ctx, event, effect, command_id)
          end
      end

    maybe_wrap_activity(raw, effect, opts, command_id)
  end

  def run({:workflow_log, level, message, metadata} = effect, {:command, command_base}) do
    validate_log!(level, message, metadata)
    advance(effect, fn -> :ok end, fn _ctx -> command_base end)
  end

  def run({:await_any, names, opts} = effect, {:command, command_base}) do
    ctx = fetch_context!(effect)
    SignalWait.validate_any!(names, opts, ctx.workflow_module)
    # Bind dynamic candidates and timeout to the replay and snapshot identity.
    command = put_elem(command_base, 4, hash_term({names, opts}))
    wait = {:await_signal, names, opts}
    advance(wait, fn -> compute_live(wait) end, fn _ctx -> command end)
  end

  def run({:await_signal, names, _opts}, _command) when is_list(names) do
    raise ArgumentError, "use await_any to wait for multiple signal names"
  end

  def run(effect, {:command, command_base}) do
    advance(effect, fn -> compute_live(effect) end, fn _ctx -> command_base end)
  end

  @doc """
  Schedule a batch of activities and return their results in declared order.

  The public surface is `activity_all/1` in `Continuum.Workflow`.

  All members of a batch are scheduled under one `lock_and_validate_run!`, then
  the run suspends once. Terminals arrive in whatever order the workers finish,
  so replay reassociates them by `command_id` rather than by history position:
  the command base carries each member's index, and the journaled
  `input_hash` is compared on replay the way `child_started` compares its own.
  Position alone would hand `Pricing.quote(a)` the result of `Pricing.quote(c)`
  for three same-MFA calls whose terminals landed out of order, and the
  commutative matcher would consume all three without raising.
  """
  @doc since: "0.8.0"
  def run_all(mfas, {:command, command_base}) when is_list(mfas) do
    effect = {:activity_batch, mfas}
    ctx = fetch_context!(effect)
    {ctx, items} = batch_items(ctx, mfas, command_base)
    Context.put(ctx)

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, step} ->
        replay_batch_snapshot_step!(ctx, step, items)

      :none ->
        case history_event(ctx, ctx.cursor) do
          :compacted_gap ->
            raise Continuum.ReplayDriftError,
              run_id: ctx.run_id,
              cursor: ctx.cursor,
              expected: :snapshot_step,
              actual: effect

          nil ->
            live_activity_batch!(ctx, items)

          _event ->
            replay_activity_batch!(ctx, items)
        end
    end
  end

  @doc false
  def run_map(inputs, {mod, fun}, opts, {:command, command_base}) when is_list(inputs) do
    opts = Keyword.validate!(opts, [:concurrency, :key])
    concurrency = Keyword.fetch!(opts, :concurrency)

    unless is_integer(concurrency) and concurrency in 1..1_000 do
      raise ArgumentError, "activity_map concurrency must be an integer from 1 to 1,000"
    end

    Continuum.DurableTerm.validate!(inputs, :activity_map_input)
    keys = map_keys!(inputs, Keyword.get(opts, :key))

    shape = %{
      count: length(inputs),
      concurrency: concurrency,
      input_hash: hash_term({keys, inputs})
    }

    # Commit a manifest before any window, including an empty map. Comparing
    # the entire input catches drift in work that has not been scheduled yet.
    run({:activity_map, shape}, {:command, command_base})

    inputs
    |> Enum.chunk_every(concurrency)
    |> Enum.with_index()
    |> Enum.flat_map(fn {window, index} ->
      run_all(
        Enum.map(window, &{mod, fun, [&1]}),
        {:command, :erlang.append_element(command_base, {:window, index})}
      )
    end)
  end

  def run_map(_inputs, _activity, _opts, _command),
    do: raise(ArgumentError, "activity_map expects a durable list")

  defp map_keys!(_inputs, nil), do: :positions

  defp map_keys!(inputs, field) when is_atom(field) do
    keys = Enum.map(inputs, &Map.fetch!(&1, field))

    if MapSet.size(MapSet.new(keys)) != length(keys),
      do: raise(ArgumentError, "activity_map keys must be unique")

    keys
  end

  defp map_keys!(_inputs, _key),
    do: raise(ArgumentError, "activity_map key must name a map field")

  # The index lives in the command base so two members with the same MFA are
  # distinguishable; the input hash lives in the event and is compared on
  # replay, so argument drift is loud without argument *values* becoming part
  # of command identity (which they are not for a plain `activity`).
  defp batch_items(ctx, mfas, command_base) do
    mfas
    |> Enum.with_index()
    |> Enum.map_reduce(ctx, fn {{mod, fun, args}, index}, acc ->
      {acc, command_id} = assign_command_id(acc, :erlang.append_element(command_base, index))

      {%{
         mfa: {mod, fun, args},
         index: index,
         command_id: command_id,
         input_hash: hash_term({mod, fun, args})
       }, acc}
    end)
    |> then(fn {items, ctx} -> {ctx, items} end)
  end

  defp live_activity_batch!(
         %{journal: Continuum.Runtime.Journal.ReadOnly} = ctx,
         items
       ) do
    refuse_live!(ctx, {:activity_batch, Enum.map(items, & &1.mfa)})
  end

  defp live_activity_batch!(%{journal: journal} = ctx, items) when is_durable_journal(journal) do
    scheduled = Enum.map(items, &batch_schedule(ctx, &1))

    :ok =
      ctx.journal.schedule_activity_batch!(
        ctx.instance,
        ctx.run_id,
        scheduled,
        ctx.lease_token
      )

    Enum.each(scheduled, fn %{event: event, task: task} ->
      Telemetry.execute([:continuum, :activity, :scheduled], %{}, %{
        run_id: ctx.run_id,
        task_id: task.id,
        mfa: event.mfa,
        seq: event.seq
      })
    end)

    suspend!({:activity_batch_pending, Enum.map(scheduled, & &1.task.id)})
  end

  # In-memory batches run inline in declared order, which is one valid arrival
  # order, and journal the same two-phase event stream a durable batch does —
  # so a history captured in memory replays through the same loop.
  defp live_activity_batch!(ctx, items) do
    ctx =
      Enum.reduce(items, ctx, fn item, acc ->
        event = %{
          type: :activity_batch_scheduled,
          task_id: nil,
          mfa: item.mfa,
          index: item.index,
          input_hash: item.input_hash,
          command_id: item.command_id,
          seq: acc.cursor
        }

        append_batch_event!(acc, event)
      end)

    {results, ctx} =
      Enum.map_reduce(items, ctx, fn item, acc ->
        {mod, fun, args} = item.mfa
        result = inline_batch_result(acc, mod, fun, args)
        {result, append_batch_event!(acc, batch_terminal_event(item, result, acc.cursor))}
      end)

    Context.put(ctx)
    results
  end

  defp inline_batch_result(ctx, mod, fun, args) do
    run_inline_activity(ctx, mod, fun, args)
  rescue
    stub_error in Continuum.ActivityStubError ->
      reraise stub_error, __STACKTRACE__

    exception ->
      {:error,
       Continuum.Runtime.ActivityWorker.normalize_error(
         {:activity_exception, exception, __STACKTRACE__}
       )}
  catch
    :throw, {@suspend_token, _} = token ->
      throw(token)

    :throw, {:continuum_continued_as_new, _} = token ->
      throw(token)

    kind, reason ->
      {:error,
       Continuum.Runtime.ActivityWorker.normalize_error(
         {:activity_catch, kind, reason, __STACKTRACE__}
       )}
  end

  defp batch_terminal_event(item, {:error, error}, seq) do
    %{
      type: :activity_failed,
      mfa: item.mfa,
      error: error,
      attempt: 1,
      command_id: item.command_id,
      seq: seq
    }
  end

  defp batch_terminal_event(item, result, seq) do
    %{
      type: :activity_completed,
      mfa: item.mfa,
      payload: result,
      command_id: item.command_id,
      seq: seq
    }
  end

  defp append_batch_event!(ctx, event) do
    :ok = apply(ctx.journal, :append!, [ctx.instance, ctx.run_id, event, ctx.lease_token])

    ctx
    |> Context.append_history(event)
    |> Map.put(:cursor, ctx.cursor + 1)
  end

  defp batch_schedule(ctx, item) do
    task_id = Ecto.UUID.generate()
    {mod, _fun, args} = item.mfa
    policy = activity_policy(mod, args, [])
    seq = ctx.cursor + item.index

    event = %{
      type: :activity_batch_scheduled,
      task_id: task_id,
      mfa: item.mfa,
      index: item.index,
      input_hash: item.input_hash,
      command_id: item.command_id,
      seq: seq
    }

    task = %{
      id: task_id,
      seq: seq,
      mfa: item.mfa,
      opts: [],
      retry: Continuum.Activity.Policy.retry_options(policy),
      timeout_ms: policy.timeout_ms,
      heartbeat_timeout_ms: policy.heartbeat_timeout_ms,
      idempotency_key: policy.idempotency_key,
      context?: activity_context?(mod),
      queue: activity_queue(mod, []),
      priority: activity_priority(mod, []),
      command_id: item.command_id,
      parallel_batch?: true
    }

    %{event: event, task: task}
  end

  defp replay_activity_batch!(ctx, items) do
    with {:ok, cursor} <- replay_batch_schedules(ctx, items),
         {:ok, cursor, results} <-
           replay_batch_terminals(ctx, cursor, Map.new(items, &{&1.command_id, &1}), %{}) do
      # The cursor moves only once the whole batch is accounted for: a partly
      # completed batch must replay from its first schedule next time, not from
      # the middle of itself.
      Context.put(%{ctx | cursor: cursor})
      Enum.map(items, &Map.fetch!(results, &1.command_id))
    else
      :pending ->
        suspend!({:activity_batch_pending, Enum.map(items, & &1.command_id)})

      {:mismatch, event} ->
        raise Continuum.ReplayDriftError,
          run_id: ctx.run_id,
          cursor: ctx.cursor,
          expected: event,
          actual: {:activity_batch, Enum.map(items, & &1.mfa)}
    end
  end

  defp replay_batch_schedules(ctx, items) do
    Enum.reduce_while(items, {:ok, ctx.cursor}, fn item, {:ok, cursor} ->
      case history_event(ctx, cursor) do
        %{type: :activity_batch_scheduled} = event ->
          if batch_schedule_matches?(event, item),
            do: {:cont, {:ok, cursor + 1}},
            else: {:halt, {:mismatch, event}}

        nil ->
          {:halt, :pending}

        other ->
          {:halt, {:mismatch, other}}
      end
    end)
  end

  defp batch_schedule_matches?(event, item) do
    command_matches?(event, item.command_id) and
      Map.get(event, :index) == item.index and
      batch_input_matches?(event, item) and
      same_activity?(Map.get(event, :mfa), item.mfa)
  end

  # `nil` keeps histories journaled before the hash was captured replayable,
  # matching how `child_started` treats a missing `input_hash`.
  defp batch_input_matches?(event, item) do
    case Map.get(event, :input_hash) do
      nil -> true
      hash -> hash == item.input_hash
    end
  end

  defp same_activity?({mod, fun, _args}, {mod, fun, _other}), do: true
  defp same_activity?(_journaled, _commanded), do: false

  defp replay_batch_terminals(_ctx, cursor, pending, results) when map_size(pending) == 0 do
    {:ok, cursor, results}
  end

  defp replay_batch_terminals(ctx, cursor, pending, results) do
    case history_event(ctx, cursor) do
      %{type: :activity_completed, payload: payload} = event ->
        pop_batch_terminal(ctx, cursor, pending, results, event, payload)

      %{type: :activity_failed, error: error} = event ->
        pop_batch_terminal(ctx, cursor, pending, results, event, {:error, error})

      nil ->
        :pending

      other ->
        {:mismatch, other}
    end
  end

  defp pop_batch_terminal(ctx, cursor, pending, results, event, result) do
    command_id = Map.get(event, :command_id)

    case Map.pop(pending, command_id) do
      {nil, _pending} ->
        {:mismatch, event}

      {item, pending} ->
        if same_activity?(Map.get(event, :mfa), item.mfa) do
          replay_batch_terminals(
            ctx,
            cursor + 1,
            pending,
            Map.put(results, command_id, result)
          )
        else
          {:mismatch, event}
        end
    end
  end

  defp replay_batch_snapshot_step!(ctx, %{effect_type: :activity_batch} = step, items) do
    expected_ids = Enum.map(items, & &1.command_id)
    expected_shape = Enum.map(items, fn item -> activity_shape(item.mfa) end)
    expected_input_hashes = Enum.map(items, & &1.input_hash)

    if Map.get(step, :command_ids) == expected_ids and
         Map.get(step, :shape) == expected_shape and
         Map.get(step, :input_hashes) == expected_input_hashes do
      Context.put(%{ctx | cursor: ctx.cursor + Map.fetch!(step, :advance_by)})
      results = Map.fetch!(step, :results)
      Enum.map(expected_ids, &Map.fetch!(results, &1))
    else
      raise_batch_snapshot_drift(ctx, step, items)
    end
  end

  defp replay_batch_snapshot_step!(ctx, step, items) do
    raise_batch_snapshot_drift(ctx, step, items)
  end

  defp raise_batch_snapshot_drift(ctx, step, items) do
    raise Continuum.ReplayDriftError,
      run_id: ctx.run_id,
      cursor: ctx.cursor,
      expected: step,
      actual: {:activity_batch, Enum.map(items, & &1.mfa)}
  end

  defp activity_shape({mod, fun, args}), do: {mod, fun, length(args || [])}

  @doc """
  Run the compensation of one successful compensated activity.

  Schedules `ref.compensate` through the activity worker (Postgres) or runs it
  inline (in-memory), journaling `compensation_scheduled`/`compensation_completed`
  (or `compensation_failed`), then removes the activity from the pending
  compensation set. Returns `{:ok, result}` or `{:error, reason}`.
  """
  @doc since: "0.3.0"
  def compensate(ref_or_ok, {:command, command_base}) do
    ref = unwrap_ref(ref_or_ok)
    ctx = fetch_context!({:compensate, ref.activity_id})

    {ctx, command_id} =
      assign_command_id(ctx, :erlang.append_element(command_base, ref.activity_id))

    Context.put(ctx)

    result = do_compensation(ref.activity_id, ref.compensate, command_id)
    mark_compensated(ref.activity_id)
    result
  end

  @doc """
  Run all pending compensations in LIFO order (most-recent first).

  Each entry is scheduled as a deterministic compensation effect with a stable
  per-item command id derived from the call site, the target activity id, and
  the LIFO index. Returns `:ok`.
  """
  @doc since: "0.3.0"
  def compensate_all(command, opts \\ [])

  def compensate_all({:command, command_base}, opts) do
    ctx = fetch_context!(:compensate_all)

    case Keyword.get(opts, :mode, :sequential) do
      :sequential ->
        run_compensate_all(ctx.compensation_stack, command_base, 0)

      :parallel ->
        run_parallel_compensate_all(ctx.compensation_stack, command_base)

      other ->
        raise ArgumentError,
              "expected compensate_all mode to be :sequential or :parallel, got: #{inspect(other)}"
    end

    :ok
  end

  @doc """
  Start a child workflow asynchronously and return a `%Continuum.ChildRef{}`.

  The child run id is derived deterministically from the parent run id, the
  start command id, and any `id:` option. A durable start skips IDs still
  reserved by an earlier run. Replay always uses the recorded ID. The child
  inherits the parent's trace context.
  """
  @doc since: "0.3.0"
  def start_child(workflow, input, opts, {:command, command_base}) do
    ctx = fetch_context!(:start_child)
    {ctx, command_id} = assign_command_id(ctx, command_base)
    Context.put(ctx)
    effect = {:start_child, workflow, input, opts}

    child_run_id =
      case snapshot_step(ctx, ctx.cursor) do
        {:ok, step} ->
          replay_snapshot_step!(ctx, step, effect, command_id)

        :none ->
          case history_event(ctx, ctx.cursor) do
            :compacted_gap ->
              raise Continuum.ReplayDriftError,
                run_id: ctx.run_id,
                cursor: ctx.cursor,
                expected: :snapshot_step,
                actual: effect

            nil ->
              live_start_child!(ctx, workflow, input, opts, command_id)

            event ->
              replay_event!(ctx, event, effect, command_id)
          end
      end

    %Continuum.ChildRef{
      child_run_id: child_run_id,
      start_command_id: command_id,
      workflow: workflow
    }
  end

  @doc """
  Complete this run as `{:continued, next_run_id}` and start a fresh run on the
  same workflow with new input. Throws the `:continuum_continued_as_new`
  sentinel; the engine acknowledges it and stops without re-entering the
  workflow.
  """
  @doc since: "0.3.0"
  def continue_as_new(input, {:command, command_base}) do
    ctx = fetch_context!(:continue_as_new)
    {ctx, command_id} = assign_command_id(ctx, command_base)
    Context.put(ctx)

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, %{effect_type: :continue_as_new} = step} ->
        if command_matches?(step, command_id) and continued_input_matches?(step, input) do
          continue_throw!(Map.get(step, :result))
        else
          raise_continue_drift(ctx, step, command_id)
        end

      {:ok, step} ->
        raise_continue_drift(ctx, step, command_id)

      :none ->
        case history_event(ctx, ctx.cursor) do
          :compacted_gap ->
            raise_continue_drift(ctx, :snapshot_step, command_id)

          nil ->
            live_continue_as_new!(ctx, input, command_id)

          %{type: :run_continued_as_new} = event ->
            if command_matches?(event, command_id) and continued_input_matches?(event, input) do
              continue_throw!(Map.get(event, :next_run_id))
            else
              raise_continue_drift(ctx, event, command_id)
            end

          other ->
            raise_continue_drift(ctx, other, command_id)
        end
    end
  end

  # `nil` keeps histories/snapshots recorded before the hash was journaled
  # replayable, exactly like `command_matches?/2` does for old command ids.
  defp continued_input_matches?(event_or_step, input) do
    case Map.get(event_or_step, :next_input_hash) do
      nil -> true
      hash -> hash == hash_term(input)
    end
  end

  @doc """
  Suspend until the child referenced by `ref` terminates; return its result.

  Returns the child's result on completion, `{:error, error}` on child failure,
  and `{:error, :child_cancelled}` if the child was cancelled.
  """
  @doc since: "0.3.0"
  def await_child(%Continuum.ChildRef{} = ref, {:command, command_base}) do
    ctx = fetch_context!(:await_child)
    {ctx, command_id} = assign_command_id(ctx, command_base)
    Context.put(ctx)
    effect = {:await_child, ref.child_run_id}

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, step} ->
        replay_snapshot_step!(ctx, step, effect, command_id)

      :none ->
        case history_event(ctx, ctx.cursor) do
          :compacted_gap ->
            raise Continuum.ReplayDriftError,
              run_id: ctx.run_id,
              cursor: ctx.cursor,
              expected: :snapshot_step,
              actual: effect

          nil ->
            live_await_child!(ctx, ref, command_id)

          event ->
            replay_event!(ctx, event, effect, command_id)
        end
    end
  end

  # ---------------------------------------------------------------------------

  # `{:patched, name}` is the only effect that may return *without advancing the
  # cursor*: it does so when replaying pre-patch history, so a run recorded
  # before the patch line existed stays on its original branch. The non-advance
  # is conditioned on `command_id` lookahead, not just type lookahead, so two
  # `patched?/1` calls at distinct command_ids each independently take this
  # branch on the same old history without consuming a downstream event of
  # another shape. The first decision for each patch name is memoized for the
  # whole run attempt; a later live-tail call journals that decision and
  # advances, so one run cannot mix pre- and post-patch branches.
  defp advance({:patched, patch_name} = effect, _live_compute, command_base_fun) do
    ctx = fetch_context!(effect)
    {ctx, command_id} = assign_command_id(ctx, command_base_fun.(ctx))
    Context.put(ctx)

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, step} ->
        replay_patched_step(ctx, step, patch_name, command_id)

      :none ->
        case history_event(ctx, ctx.cursor) do
          nil when ctx.journal == Continuum.Runtime.Journal.ReadOnly ->
            refuse_live!(ctx, effect)

          nil ->
            journal_patched!(ctx, patch_name, command_id)

          %{type: :patched} = event ->
            replay_patched_event!(ctx, event, patch_name, command_id)

          :compacted_gap ->
            patched_miss(ctx, patch_name)

          _other ->
            patched_miss(ctx, patch_name)
        end
    end
  end

  defp advance(effect, live_compute, command_base_fun) do
    ctx = fetch_context!(effect)
    {ctx, command_id} = assign_command_id(ctx, command_base_fun.(ctx))
    Context.put(ctx)

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, step} ->
        replay_snapshot_step!(ctx, step, effect, command_id)

      :none ->
        case history_event(ctx, ctx.cursor) do
          :compacted_gap ->
            raise Continuum.ReplayDriftError,
              run_id: ctx.run_id,
              cursor: ctx.cursor,
              expected: :snapshot_step,
              actual: effect

          nil ->
            live_tail!(ctx, effect, live_compute, command_id)

          event ->
            # Replay: validate and return.
            replay_event!(ctx, event, effect, command_id)
        end
    end
  end

  defp compute_live({:side_effect, _kind} = _effect) do
    raise "Continuum.Runtime.Effect.run/2 invoked for side_effect without producer"
  end

  defp compute_live({:activity, {_mod, _fun, _args}, _opts}) do
    raise "Continuum.Runtime.Effect.run/2 invoked for activity without scheduler"
  end

  defp compute_live({:patched, _name}), do: true

  defp compute_live({:activity_map, _shape}), do: :ok

  defp compute_live({:compensation, _target_id, _mfa}) do
    raise "Continuum.Runtime.Effect: compensation must run through do_compensation/3"
  end

  defp compute_live({:await_signal, _name, _opts}) do
    suspend!(:awaiting_signal)
  end

  defp compute_live({:timer, _ms}) do
    suspend!(:awaiting_timer)
  end

  defp compute_live({:workflow_log, _level, _message, _metadata}), do: :ok

  defp journal_live!(ctx, effect, result, command_id) do
    event = encode_event(effect, result, ctx.cursor, command_id)

    new_ctx =
      ctx
      |> Context.append_history(event)
      |> Map.put(:cursor, ctx.cursor + 1)

    Context.put(new_ctx)
    apply(ctx.journal, :append!, [ctx.instance, ctx.run_id, event, ctx.lease_token])
  end

  defp live_tail!(
         %{journal: Continuum.Runtime.Journal.ReadOnly} = ctx,
         effect,
         _live_compute,
         _command_id
       ) do
    refuse_live!(ctx, effect)
  end

  defp live_tail!(
         %{journal: journal} = ctx,
         {:activity, {mod, fun, args}, opts},
         _live_compute,
         command_id
       )
       when is_durable_journal(journal) do
    task_id = Ecto.UUID.generate()
    policy = activity_policy(mod, args, opts)

    event = %{
      type: :activity_scheduled,
      task_id: task_id,
      mfa: {mod, fun, args},
      opts: opts,
      command_id: command_id,
      seq: ctx.cursor
    }

    task = %{
      id: task_id,
      seq: ctx.cursor,
      mfa: {mod, fun, args},
      opts: opts,
      retry: Continuum.Activity.Policy.retry_options(policy),
      timeout_ms: policy.timeout_ms,
      heartbeat_timeout_ms: policy.heartbeat_timeout_ms,
      idempotency_key: policy.idempotency_key,
      context?: activity_context?(mod),
      queue: activity_queue(mod, opts),
      priority: activity_priority(mod, opts),
      command_id: command_id
    }

    :ok =
      ctx.journal.schedule_activity!(
        ctx.instance,
        ctx.run_id,
        event,
        task,
        ctx.lease_token
      )

    Telemetry.execute([:continuum, :activity, :scheduled], %{}, %{
      run_id: ctx.run_id,
      task_id: task_id,
      mfa: {mod, fun, args},
      seq: ctx.cursor
    })

    suspend!({:activity_pending, task_id})
  end

  defp live_tail!(
         %{journal: journal} = ctx,
         {:timer, ms},
         _live_compute,
         command_id
       )
       when is_durable_journal(journal) do
    timer_id = Ecto.UUID.generate()

    fires_at =
      DateTime.utc_now()
      |> SQL.add_utc(ms, :millisecond)
      |> DateTime.truncate(:microsecond)

    event = %{
      type: :timer_started,
      timer_id: timer_id,
      duration_ms: ms,
      fires_at: fires_at,
      command_id: command_id,
      seq: ctx.cursor
    }

    timer = %{id: timer_id, fires_at: fires_at}

    :ok =
      ctx.journal.schedule_timer!(
        ctx.instance,
        ctx.run_id,
        event,
        timer,
        ctx.lease_token
      )

    Telemetry.execute([:continuum, :timer, :scheduled], %{duration_ms: ms}, %{
      run_id: ctx.run_id,
      timer_id: timer_id,
      fires_at: fires_at,
      seq: ctx.cursor
    })

    suspend!({:timer_pending, timer_id})
  end

  defp live_tail!(ctx, {:timer, ms}, _live_compute, command_id) do
    timer_id = Ecto.UUID.generate()

    fires_at =
      DateTime.utc_now()
      |> SQL.add_utc(ms, :millisecond)
      |> DateTime.truncate(:microsecond)

    event = %{
      type: :timer_started,
      timer_id: timer_id,
      duration_ms: ms,
      fires_at: fires_at,
      command_id: command_id,
      seq: ctx.cursor
    }

    :ok = apply(ctx.journal, :append!, [ctx.instance, ctx.run_id, event, ctx.lease_token])

    Telemetry.execute([:continuum, :timer, :scheduled], %{duration_ms: ms}, %{
      run_id: ctx.run_id,
      timer_id: timer_id,
      fires_at: fires_at,
      seq: ctx.cursor
    })

    suspend!({:timer_pending, timer_id})
  end

  # A single signal_received event cannot represent the alternatives.
  defp live_tail!(ctx, {:await_signal, names, opts}, _live_compute, command_id)
       when is_list(names) do
    schedule_signal_await!(ctx, names, opts, command_id)
  end

  defp live_tail!(
         %{journal: journal} = ctx,
         {:await_signal, name, opts},
         _live_compute,
         command_id
       )
       when is_durable_journal(journal) do
    case ctx.journal.consume_pending_signal!(
           ctx.instance,
           ctx.run_id,
           name,
           command_id,
           ctx.cursor,
           ctx.lease_token
         ) do
      {:ok, payload, winner_event} ->
        Context.put(
          ctx
          |> Context.append_history(winner_event)
          |> Map.put(:cursor, ctx.cursor + 1)
        )

        Telemetry.execute([:continuum, :signal, :received], %{}, %{
          run_id: ctx.run_id,
          signal_name: name
        })

        payload

      :none ->
        schedule_signal_await!(ctx, name, opts, command_id)
    end
  end

  # Non-durable journals buffer delivered signals per run (see
  # `Journal.InMemory.deliver_signal!/4`); a live await consumes the matching
  # buffered payload — mirroring the Postgres fast path, where a signal already
  # in the mailbox is journaled directly as `signal_received` — or suspends
  # until delivery wakes the engine.
  defp live_tail!(ctx, {:await_signal, name, _opts} = effect, _live_compute, command_id) do
    buffered =
      if function_exported?(ctx.journal, :consume_buffered_signal!, 3) do
        ctx.journal.consume_buffered_signal!(ctx.instance, ctx.run_id, name)
      else
        :none
      end

    case buffered do
      {:ok, payload} ->
        journal_live!(ctx, effect, payload, command_id)

        Telemetry.execute([:continuum, :signal, :received], %{}, %{
          run_id: ctx.run_id,
          signal_name: name
        })

        payload

      :none ->
        suspend!({:awaiting_signal, name})
    end
  end

  defp live_tail!(
         ctx,
         {:activity, {mod, fun, args}, _opts} = effect,
         _live_compute,
         command_id
       ) do
    Telemetry.execute([:continuum, :activity, :started], %{}, %{
      run_id: ctx.run_id,
      mfa: {mod, fun, args}
    })

    # Same exception normalization as the durable worker
    # (`ActivityWorker.run_activity/1`): a raising activity hands the workflow
    # an `{:error, error}` value instead of crashing the run, so saga branches
    # take the same control path under `Continuum.Test.start_synchronous/3`
    # as in production.
    outcome =
      try do
        {:ok, run_inline_activity(ctx, mod, fun, args)}
      rescue
        # A stub that raises is a valid way to drive a failure branch, so it
        # normalizes like a real activity. A stub with the wrong arity or an
        # unjournalable return is a bug in the test, not an activity failure.
        stub_error in Continuum.ActivityStubError ->
          reraise stub_error, __STACKTRACE__

        exception ->
          {:error,
           Continuum.Runtime.ActivityWorker.normalize_error(
             {:activity_exception, exception, __STACKTRACE__}
           )}
      catch
        # Inline activities execute in the workflow process; engine control
        # throws from a nested effect must keep unwinding to the engine, not
        # be flattened into an activity error.
        :throw, {@suspend_token, _} = token ->
          throw(token)

        :throw, {:continuum_continued_as_new, _} = token ->
          throw(token)

        kind, reason ->
          {:error,
           Continuum.Runtime.ActivityWorker.normalize_error(
             {:activity_catch, kind, reason, __STACKTRACE__}
           )}
      end

    case outcome do
      {:ok, result} ->
        journal_live!(ctx, effect, result, command_id)

        Telemetry.execute([:continuum, :activity, :completed], %{}, %{
          run_id: ctx.run_id,
          mfa: {mod, fun, args}
        })

        result

      {:error, error} ->
        journal_live!(ctx, effect, {:error, error}, command_id)

        Telemetry.execute([:continuum, :activity, :failed], %{}, %{
          run_id: ctx.run_id,
          mfa: {mod, fun, args},
          error: error
        })

        {:error, error}
    end
  end

  defp live_tail!(
         ctx,
         {:workflow_log, level, message, metadata} = effect,
         _live_compute,
         command_id
       ) do
    journal_live!(ctx, effect, :ok, command_id)

    Logger.log(
      level,
      message,
      Keyword.merge(metadata,
        continuum_run_id: ctx.run_id,
        continuum_workflow: ctx.workflow_module,
        continuum_replay: false
      )
    )

    Telemetry.execute([:continuum, :workflow, :log], %{count: 1}, %{
      run_id: ctx.run_id,
      workflow: ctx.workflow_module,
      level: level,
      message: message,
      metadata: metadata
    })

    :ok
  end

  defp live_tail!(ctx, effect, live_compute, command_id) do
    result = live_compute.()
    journal_live!(ctx, effect, result, command_id)
    result
  end

  defp schedule_signal_await!(ctx, name, opts, command_id) do
    event =
      %{
        type: :signal_awaited,
        name: name,
        opts: opts,
        command_id: command_id,
        seq: ctx.cursor
      }
      |> Map.merge(signal_timeout(ctx, name, opts))

    :ok =
      ctx.journal.schedule_signal_await!(
        ctx.instance,
        ctx.run_id,
        event,
        ctx.lease_token
      )

    Telemetry.execute([:continuum, :signal, :awaited], %{}, %{
      run_id: ctx.run_id,
      signal_name: name,
      seq: ctx.cursor
    })

    case ctx.journal.resolve_signal_await(
           ctx.instance,
           ctx.run_id,
           event,
           ctx.lease_token
         ) do
      {:ok, payload, winner_event} ->
        Context.put(
          ctx
          |> Context.append_history(event)
          |> Context.append_history(winner_event)
          |> Map.put(:cursor, ctx.cursor + 2)
        )

        Telemetry.execute([:continuum, :signal, :received], %{}, %{
          run_id: ctx.run_id,
          signal_name: winner_event.name
        })

        SignalWait.result(name, winner_event.name, payload)

      {:timeout, winner_event} ->
        Context.put(
          ctx
          |> Context.append_history(event)
          |> Context.append_history(winner_event)
          |> Map.put(:cursor, ctx.cursor + 2)
        )

        :timeout

      :none ->
        suspend!({:awaiting_signal, name})
    end
  end

  # --- Compensation (saga DSL) ----------------------------------------------

  defp run_compensate_all([], _command_base, _index), do: :ok

  defp run_compensate_all([{target_id, mfa} | rest], command_base, index) do
    ctx = Context.get()

    item_base =
      command_base
      |> :erlang.append_element(target_id)
      |> :erlang.append_element(index)

    {ctx, command_id} = assign_command_id(ctx, item_base)
    Context.put(ctx)

    _result = do_compensation(target_id, mfa, command_id)
    mark_compensated(target_id)
    run_compensate_all(rest, command_base, index + 1)
  end

  defp run_parallel_compensate_all([], _command_base), do: :ok

  defp run_parallel_compensate_all(stack, command_base) do
    ctx = Context.get()
    {ctx, items} = parallel_compensation_items(ctx, stack, command_base)
    Context.put(ctx)

    if parallel_compensation_batch?(ctx) do
      do_parallel_compensations(items)
    else
      Enum.each(items, fn item ->
        _result = do_compensation(item.target_id, item.mfa, item.command_id)
        mark_compensated(item.target_id)
      end)
    end
  end

  # Durable batches record every schedule before their unordered results.
  # Inline histories contain only results. Read-only replay must distinguish
  # the two without opting into the durable adapter's live write path.
  defp parallel_compensation_batch?(%{journal: Continuum.Runtime.Journal.ReadOnly} = ctx),
    do: match?(%{type: :compensation_scheduled}, history_event(ctx, ctx.cursor))

  defp parallel_compensation_batch?(ctx), do: Continuum.Runtime.Journal.durable?(ctx.journal)

  defp parallel_compensation_items(ctx, stack, command_base) do
    Enum.map_reduce(Enum.with_index(stack), ctx, fn {{target_id, mfa}, index}, acc ->
      item_base =
        command_base
        |> :erlang.append_element(target_id)
        |> :erlang.append_element(index)

      {acc, command_id} = assign_command_id(acc, item_base)
      {%{target_id: target_id, mfa: mfa, index: index, command_id: command_id}, acc}
    end)
    |> then(fn {items, ctx} -> {ctx, items} end)
  end

  defp do_parallel_compensations(items) do
    ctx = Context.get()

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, step} ->
        replay_parallel_snapshot_step!(ctx, step, items)

      :none ->
        case history_event(ctx, ctx.cursor) do
          :compacted_gap ->
            raise Continuum.ReplayDriftError,
              run_id: ctx.run_id,
              cursor: ctx.cursor,
              expected: :snapshot_step,
              actual: {:compensate_all, :parallel}

          nil ->
            live_parallel_compensations!(ctx, items)

          _event ->
            replay_parallel_compensations!(ctx, items)
        end
    end
  end

  defp replay_parallel_snapshot_step!(ctx, step, [
         %{target_id: target_id, mfa: mfa, command_id: command_id}
       ]) do
    _result = replay_snapshot_step!(ctx, step, {:compensation, target_id, mfa}, command_id)
    mark_compensated(target_id)
    :ok
  end

  defp replay_parallel_snapshot_step!(ctx, step, items) do
    raise Continuum.ReplayDriftError,
      run_id: ctx.run_id,
      cursor: ctx.cursor,
      expected: step,
      actual: {:compensate_all, :parallel, length(items)}
  end

  defp live_parallel_compensations!(%{journal: Continuum.Runtime.Journal.ReadOnly} = ctx, _items),
    do: refuse_live!(ctx, {:compensate_all, :parallel})

  defp live_parallel_compensations!(ctx, items) do
    scheduled =
      Enum.map(items, fn item ->
        task_id = Ecto.UUID.generate()
        {mod, _fun, args} = item.mfa
        policy = activity_policy(mod, args, [])
        seq = ctx.cursor + item.index

        event = %{
          type: :compensation_scheduled,
          target_activity_id: item.target_id,
          mfa: item.mfa,
          attempt: 1,
          command_id: item.command_id,
          seq: seq
        }

        task = %{
          id: task_id,
          seq: seq,
          kind: :compensation,
          target_activity_id: item.target_id,
          mfa: item.mfa,
          opts: [],
          retry: Continuum.Activity.Policy.retry_options(policy),
          timeout_ms: policy.timeout_ms,
          heartbeat_timeout_ms: policy.heartbeat_timeout_ms,
          idempotency_key: policy.idempotency_key,
          context?: activity_context?(mod),
          queue: activity_queue(mod, []),
          priority: activity_priority(mod, []),
          command_id: item.command_id,
          parallel_batch?: true
        }

        %{event: event, task: task}
      end)

    :ok =
      ctx.journal.schedule_compensations!(
        ctx.instance,
        ctx.run_id,
        scheduled,
        ctx.lease_token
      )

    Enum.each(scheduled, fn %{event: event, task: task} ->
      Telemetry.execute([:continuum, :compensation, :scheduled], %{}, %{
        run_id: ctx.run_id,
        target_activity_id: event.target_activity_id,
        task_id: task.id,
        mfa: event.mfa,
        seq: event.seq
      })
    end)

    suspend!({:parallel_compensation_pending, Enum.map(items, & &1.target_id)})
  end

  defp replay_parallel_compensations!(ctx, items) do
    expected_by_command = Map.new(items, &{&1.command_id, &1})

    with {:ok, cursor, pending} <- replay_parallel_schedules(ctx, items, expected_by_command),
         {:ok, cursor} <- replay_parallel_terminals(ctx, cursor, pending) do
      Context.put(%{ctx | cursor: cursor})
      Enum.each(items, &mark_compensated(&1.target_id))
      :ok
    else
      :pending ->
        suspend!({:parallel_compensation_pending, Enum.map(items, & &1.target_id)})

      {:mismatch, event} ->
        raise Continuum.ReplayDriftError,
          run_id: ctx.run_id,
          cursor: ctx.cursor,
          expected: event,
          actual: {:compensate_all, :parallel}
    end
  end

  defp replay_parallel_schedules(ctx, items, expected_by_command) do
    Enum.reduce_while(items, {:ok, ctx.cursor}, fn item, {:ok, cursor} ->
      case history_event(ctx, cursor) do
        %{type: :compensation_scheduled, target_activity_id: target_id} = event ->
          cond do
            target_id != item.target_id ->
              {:halt, {:mismatch, event}}

            not command_matches?(event, item.command_id) ->
              {:halt, {:mismatch, event}}

            not Map.has_key?(expected_by_command, Map.get(event, :command_id)) ->
              {:halt, {:mismatch, event}}

            true ->
              {:cont, {:ok, cursor + 1}}
          end

        nil ->
          {:halt, :pending}

        other ->
          {:halt, {:mismatch, other}}
      end
    end)
    |> case do
      {:ok, cursor} -> {:ok, cursor, expected_by_command}
      other -> other
    end
  end

  defp replay_parallel_terminals(_ctx, cursor, pending) when map_size(pending) == 0 do
    {:ok, cursor}
  end

  defp replay_parallel_terminals(ctx, cursor, pending) do
    case history_event(ctx, cursor) do
      %{type: type} = event when type in [:compensation_completed, :compensation_failed] ->
        command_id = Map.get(event, :command_id)

        case Map.pop(pending, command_id) do
          {nil, _pending} ->
            {:mismatch, event}

          {_item, pending} ->
            replay_parallel_terminals(ctx, cursor + 1, pending)
        end

      nil ->
        :pending

      other ->
        {:mismatch, other}
    end
  end

  defp do_compensation(target_id, mfa, command_id) do
    ctx = Context.get()
    effect = {:compensation, target_id, mfa}

    case snapshot_step(ctx, ctx.cursor) do
      {:ok, step} ->
        replay_snapshot_step!(ctx, step, effect, command_id)

      :none ->
        case history_event(ctx, ctx.cursor) do
          :compacted_gap ->
            raise Continuum.ReplayDriftError,
              run_id: ctx.run_id,
              cursor: ctx.cursor,
              expected: :snapshot_step,
              actual: effect

          nil ->
            live_compensation!(ctx, effect, command_id)

          event ->
            replay_event!(ctx, event, effect, command_id)
        end
    end
  end

  defp live_compensation!(
         %{journal: Continuum.Runtime.Journal.ReadOnly} = ctx,
         effect,
         _command_id
       ) do
    refuse_live!(ctx, effect)
  end

  defp live_compensation!(
         %{journal: journal} = ctx,
         {:compensation, target_id, {mod, _fun, args} = mfa},
         command_id
       )
       when is_durable_journal(journal) do
    task_id = Ecto.UUID.generate()
    policy = activity_policy(mod, args, [])

    event = %{
      type: :compensation_scheduled,
      target_activity_id: target_id,
      mfa: mfa,
      attempt: 1,
      command_id: command_id,
      seq: ctx.cursor
    }

    task = %{
      id: task_id,
      seq: ctx.cursor,
      kind: :compensation,
      target_activity_id: target_id,
      mfa: mfa,
      opts: [],
      retry: Continuum.Activity.Policy.retry_options(policy),
      timeout_ms: policy.timeout_ms,
      heartbeat_timeout_ms: policy.heartbeat_timeout_ms,
      idempotency_key: policy.idempotency_key,
      context?: activity_context?(mod),
      queue: activity_queue(mod, []),
      priority: activity_priority(mod, []),
      command_id: command_id
    }

    :ok =
      ctx.journal.schedule_compensation!(
        ctx.instance,
        ctx.run_id,
        event,
        task,
        ctx.lease_token
      )

    Telemetry.execute([:continuum, :compensation, :scheduled], %{}, %{
      run_id: ctx.run_id,
      target_activity_id: target_id,
      mfa: mfa,
      seq: ctx.cursor
    })

    suspend!({:compensation_pending, task_id})
  end

  defp live_compensation!(ctx, {:compensation, target_id, {mod, fun, args}} = effect, command_id) do
    Telemetry.execute([:continuum, :compensation, :scheduled], %{}, %{
      run_id: ctx.run_id,
      target_activity_id: target_id,
      mfa: {mod, fun, args}
    })

    result =
      try do
        {:ok, run_inline_activity(ctx, mod, fun, args)}
      rescue
        stub_error in Continuum.ActivityStubError -> reraise stub_error, __STACKTRACE__
        error -> {:error, error}
      catch
        kind, reason -> {:error, {kind, reason}}
      end

    journal_live!(ctx, effect, result, command_id)
    emit_compensation_result(ctx, target_id, result)
    result
  end

  defp emit_compensation_result(ctx, target_id, {:ok, _result}) do
    Telemetry.execute([:continuum, :compensation, :completed], %{}, %{
      run_id: ctx.run_id,
      target_activity_id: target_id
    })
  end

  defp emit_compensation_result(ctx, target_id, {:error, error}) do
    Telemetry.execute([:continuum, :compensation, :failed], %{}, %{
      run_id: ctx.run_id,
      target_activity_id: target_id,
      error: error
    })
  end

  # --- Child workflows -------------------------------------------------------

  defp live_start_child!(
         %{journal: Continuum.Runtime.Journal.ReadOnly} = ctx,
         workflow,
         input,
         opts,
         _command_id
       ) do
    refuse_live!(ctx, {:start_child, workflow, input, opts})
  end

  defp live_start_child!(ctx, workflow, input, opts, command_id) do
    journal = child_journal!(ctx, :start_child!, 4)
    candidate = descendant_id({ctx.run_id, command_id, Keyword.get(opts, :id)})

    event = %{
      type: :child_started,
      workflow: workflow,
      input_hash: hash_term(input),
      command_id: command_id,
      seq: ctx.cursor
    }

    child = %{
      workflow: workflow,
      input: input,
      parent_command_id: :erlang.term_to_binary(command_id),
      trace_context: ctx.trace_context,
      # Inherited so a fan-out is testable: an in-memory child starts its own
      # engine, and without the parent's stubs it would call the real activity
      # bodies. The Postgres adapter ignores this — stubs are refused there.
      activity_stubs: ctx.activity_stubs
    }

    {child_run_id, event} =
      commit_descendant(journal, candidate, fn id ->
        started = Map.put(event, :child_run_id, id)
        request = Map.merge(child, %{child_run_id: id, started_event: started})
        :ok = journal.start_child!(ctx.instance, ctx.run_id, request, ctx.lease_token)
        started
      end)

    Context.put(
      ctx
      |> Context.append_history(event)
      |> Map.put(:cursor, ctx.cursor + 1)
    )

    Telemetry.execute([:continuum, :child, :started], %{}, %{
      parent_run_id: ctx.run_id,
      child_run_id: child_run_id,
      workflow: workflow
    })

    child_run_id
  end

  defp live_await_child!(%{journal: Continuum.Runtime.Journal.ReadOnly} = ctx, ref, _command_id) do
    refuse_live!(ctx, {:await_child, ref.child_run_id})
  end

  defp live_await_child!(ctx, ref, command_id) do
    case child_journal!(ctx, :await_child_terminal!, 6).await_child_terminal!(
           ctx.instance,
           ctx.run_id,
           ref.child_run_id,
           command_id,
           ctx.cursor,
           ctx.lease_token
         ) do
      {:completed, result, winner_event} ->
        advance_await_child(ctx, winner_event)
        emit_child(ctx, :completed, ref.child_run_id)
        result

      {:failed, error, winner_event} ->
        advance_await_child(ctx, winner_event)
        emit_child(ctx, :failed, ref.child_run_id)
        {:error, error}

      {:cancelled, winner_event} ->
        advance_await_child(ctx, winner_event)
        emit_child(ctx, :failed, ref.child_run_id)
        {:error, :child_cancelled}

      :pending ->
        suspend!({:await_child, ref.child_run_id})
    end
  end

  # Child workflows are a journal capability, not an `Effect` special case: both
  # stock adapters implement them, and a third-party journal that does not gets
  # a message naming what is missing rather than an UndefinedFunctionError.
  defp child_journal!(ctx, callback, arity) do
    if function_exported?(ctx.journal, callback, arity) do
      ctx.journal
    else
      raise "child workflows require a journal implementing " <>
              "#{callback}/#{arity}; #{inspect(ctx.journal)} does not"
    end
  end

  defp advance_await_child(ctx, winner_event) do
    Context.put(
      ctx
      |> Context.append_history(winner_event)
      |> Map.put(:cursor, ctx.cursor + 1)
    )
  end

  defp emit_child(ctx, :completed, child_run_id) do
    Telemetry.execute([:continuum, :child, :completed], %{}, %{
      parent_run_id: ctx.run_id,
      child_run_id: child_run_id
    })
  end

  defp emit_child(ctx, :failed, child_run_id) do
    Telemetry.execute([:continuum, :child, :failed], %{}, %{
      parent_run_id: ctx.run_id,
      child_run_id: child_run_id
    })
  end

  # --- continue_as_new -------------------------------------------------------

  defp live_continue_as_new!(
         %{journal: journal} = ctx,
         input,
         command_id
       )
       when is_durable_journal(journal) do
    candidate = descendant_id({:continue_as_new, ctx.run_id, command_id})

    event = %{
      type: :run_continued_as_new,
      next_input_hash: hash_term(input),
      command_id: command_id,
      seq: ctx.cursor
    }

    {next_run_id, correlation_id} =
      commit_descendant(journal, candidate, fn id ->
        continued = Map.put(event, :next_run_id, id)
        journal.continue_as_new!(ctx.instance, ctx.run_id, id, input, continued, ctx.lease_token)
      end)

    Telemetry.execute([:continuum, :run, :continued_as_new], %{}, %{
      from_run_id: ctx.run_id,
      to_run_id: next_run_id,
      correlation_id: correlation_id
    })

    continue_throw!(next_run_id)
  end

  defp live_continue_as_new!(%{journal: Continuum.Runtime.Journal.ReadOnly} = ctx, input, _cid) do
    refuse_live!(ctx, {:continue_as_new, input})
  end

  defp live_continue_as_new!(_ctx, _input, _command_id) do
    raise "continue_as_new requires the Postgres journal (it is durable-only)"
  end

  defp raise_continue_drift(ctx, expected, _command_id) do
    raise Continuum.ReplayDriftError,
      run_id: ctx.run_id,
      cursor: ctx.cursor,
      expected: expected,
      actual: :continue_as_new
  end

  # Pruning can free the original parent ID while an activity result still
  # reserves a descendant. Keep the historical first choice. Only the built-in
  # durable journals guarantee that an ID rejection has rolled back both the
  # descendant and the event. Each next candidate rechecks the parent's lease,
  # and replay reads the winning ID directly from the committed event.
  defp commit_descendant(journal, id, write) do
    {id, write.(id)}
  rescue
    error in Continuum.Runtime.JournalError ->
      case error.reason do
        {op, :already_exists}
        when is_durable_journal(journal) and op in [:start_child_failed, :continue_as_new_failed] ->
          commit_descendant(journal, descendant_id({:reserved, id}), write)

        _ ->
          reraise error, __STACKTRACE__
      end
  end

  defp descendant_id(seed) do
    <<u0::48, _::4, u1::12, _::2, u2::62, _rest::binary>> =
      :crypto.hash(:sha256, :erlang.term_to_binary(seed))

    Ecto.UUID.load!(<<u0::48, 5::4, u1::12, 2::2, u2::62>>)
  end

  defp maybe_wrap_activity(raw, {:activity, mfa, _opts}, opts, command_id) do
    case Keyword.get(opts, :compensate) do
      value when value in [nil, :none] -> raw
      compensate_mfa -> wrap_compensated(raw, mfa, compensate_mfa, command_id)
    end
  end

  defp wrap_compensated({:ok, value}, mfa, compensate_mfa, activity_id) do
    ctx = Context.get()

    Context.put(%{
      ctx
      | compensation_stack: [{activity_id, compensate_mfa} | ctx.compensation_stack]
    })

    {:ok,
     %Continuum.ActivityRef{
       activity_id: activity_id,
       result: value,
       raw_result: {:ok, value},
       mfa: mfa,
       compensate: compensate_mfa
     }}
  end

  defp wrap_compensated({:error, _reason} = error, _mfa, _compensate_mfa, _activity_id), do: error

  defp wrap_compensated(other, _mfa, _compensate_mfa, _activity_id) do
    raise ArgumentError, """
    an activity scheduled with `compensate:` must return {:ok, value} or \
    {:error, reason}, got:

      #{inspect(other)}

    Wrap the activity's return in {:ok, value}, or drop the `compensate:` option \
    if the activity does not need a compensation handle.
    """
  end

  defp unwrap_ref(%Continuum.ActivityRef{} = ref), do: ref
  defp unwrap_ref({:ok, %Continuum.ActivityRef{} = ref}), do: ref

  defp unwrap_ref(other) do
    raise ArgumentError,
          "compensate/1 expects the %Continuum.ActivityRef{} returned by a compensated " <>
            "activity (or {:ok, ref}), got: #{inspect(other)}"
  end

  defp mark_compensated(activity_id) do
    ctx = Context.get()
    stack = Enum.reject(ctx.compensation_stack, fn {id, _mfa} -> id == activity_id end)
    Context.put(%{ctx | compensation_stack: stack})
  end

  defp journal_patched!(ctx, patch_name, command_id) do
    {ctx, value} = remember_patch_decision(ctx, patch_name, true)

    event = %{
      type: :patched,
      patch_name: patch_name,
      value: value,
      command_id: command_id,
      seq: ctx.cursor
    }

    :ok = apply(ctx.journal, :append!, [ctx.instance, ctx.run_id, event, ctx.lease_token])

    Context.put(
      ctx
      |> Context.append_history(event)
      |> Map.put(:cursor, ctx.cursor + 1)
    )

    emit_patched(ctx, patch_name, value)
    value
  end

  defp replay_patched_event!(ctx, %{type: :patched} = event, patch_name, command_id) do
    cond do
      command_matches?(event, command_id) and Map.get(event, :patch_name) == patch_name ->
        {ctx, value} =
          ctx
          |> Map.put(:cursor, ctx.cursor + 1)
          |> remember_patch_decision(patch_name, Map.get(event, :value))

        Context.put(ctx)
        emit_patched(ctx, patch_name, value)
        value

      command_matches?(event, command_id) ->
        # Same command site, but a different patch name was journaled here.
        raise Continuum.ReplayDriftError,
          run_id: ctx.run_id,
          cursor: ctx.cursor,
          expected: event,
          actual: {:patched, patch_name}

      true ->
        # A `patched` marker for a *different* command site sits here; this
        # call did not exist when the history was recorded.
        patched_miss(ctx, patch_name)
    end
  end

  defp replay_patched_step(ctx, %{effect_type: :patched} = step, patch_name, command_id) do
    cond do
      command_matches?(step, command_id) and Map.get(step, :shape) == patch_name ->
        {ctx, value} =
          ctx
          |> Map.put(:cursor, ctx.cursor + Map.fetch!(step, :advance_by))
          |> remember_patch_decision(patch_name, Map.get(step, :result))

        Context.put(ctx)
        emit_patched(ctx, patch_name, value)
        value

      command_matches?(step, command_id) ->
        raise Continuum.ReplayDriftError,
          run_id: ctx.run_id,
          cursor: ctx.cursor,
          expected: step,
          actual: {:patched, patch_name}

      true ->
        # A compacted `patched` marker for a different command site sits here;
        # this call did not exist when the history was recorded.
        patched_miss(ctx, patch_name)
    end
  end

  defp replay_patched_step(ctx, _step, patch_name, _command_id) do
    # A non-patched compacted step occupies this cursor → pre-patch history.
    patched_miss(ctx, patch_name)
  end

  defp patched_miss(ctx, patch_name) do
    {ctx, value} = remember_patch_decision(ctx, patch_name, false)
    Context.put(ctx)
    emit_patched(ctx, patch_name, value)
    value
  end

  defp remember_patch_decision(ctx, patch_name, observed_value) do
    case Map.fetch(ctx.patch_decisions, patch_name) do
      {:ok, value} ->
        {ctx, value}

      :error ->
        {%{ctx | patch_decisions: Map.put(ctx.patch_decisions, patch_name, observed_value)},
         observed_value}
    end
  end

  defp emit_patched(ctx, patch_name, value) do
    Telemetry.execute([:continuum, :patched, :hit], %{}, %{
      run_id: ctx.run_id,
      patch_name: patch_name,
      value: value
    })
  end

  defp replay_event!(ctx, event, effect, command_id) do
    result =
      if command_matches?(event, command_id),
        do: match_event(ctx, event, effect, command_id),
        else: :mismatch

    case result do
      {:ok, result} ->
        Context.put(%{ctx | cursor: ctx.cursor + 1})
        result

      {:ok, result, advance_by} ->
        Context.put(%{ctx | cursor: ctx.cursor + advance_by})
        result

      :pending ->
        suspend!(pending_reason(event))

      :mismatch ->
        raise Continuum.ReplayDriftError,
          run_id: ctx.run_id,
          cursor: ctx.cursor,
          expected: event,
          actual: effect
    end
  end

  defp replay_snapshot_step!(ctx, step, effect, command_id) do
    if command_matches?(step, command_id) and snapshot_step_matches?(step, effect) do
      Context.put(%{ctx | cursor: ctx.cursor + Map.fetch!(step, :advance_by)})
      Map.get(step, :result)
    else
      raise Continuum.ReplayDriftError,
        run_id: ctx.run_id,
        cursor: ctx.cursor,
        expected: step,
        actual: effect
    end
  end

  defp encode_event({:side_effect, kind}, result, seq, command_id) do
    %{type: :side_effect, kind: kind, payload: result, command_id: command_id, seq: seq}
  end

  defp encode_event({:activity_map, shape}, _result, seq, command_id) do
    %{type: :activity_map_started, shape: shape, command_id: command_id, seq: seq}
  end

  # An empty metadata list omits the key entirely, so a `log/2` call journals
  # byte-identical events to the ones it wrote before `log/3` existed.
  defp encode_event({:workflow_log, level, message, metadata}, _result, seq, command_id) do
    event = %{
      type: :workflow_log,
      level: level,
      message: message,
      command_id: command_id,
      seq: seq
    }

    if metadata == [], do: event, else: Map.put(event, :metadata, metadata)
  end

  defp encode_event({:activity, {mod, fun, args}, _opts}, result, seq, command_id) do
    %{
      type: :activity_completed,
      mfa: {mod, fun, args},
      payload: result,
      command_id: command_id,
      seq: seq
    }
  end

  defp encode_event({:await_signal, name, _opts}, payload, seq, command_id) do
    %{type: :signal_received, name: name, payload: payload, command_id: command_id, seq: seq}
  end

  defp encode_event({:timer, ms}, _result, seq, command_id) do
    %{type: :timer_fired, duration_ms: ms, command_id: command_id, seq: seq}
  end

  defp encode_event({:compensation, target_id, _mfa}, {:ok, value}, seq, command_id) do
    %{
      type: :compensation_completed,
      target_activity_id: target_id,
      result: value,
      command_id: command_id,
      seq: seq
    }
  end

  defp encode_event({:compensation, target_id, _mfa}, {:error, error}, seq, command_id) do
    %{
      type: :compensation_failed,
      target_activity_id: target_id,
      error: error,
      attempt: 1,
      command_id: command_id,
      seq: seq
    }
  end

  defp match_event(
         _ctx,
         %{type: :activity_map_started, shape: shape},
         {:activity_map, shape},
         _id
       ),
       do: {:ok, :ok}

  defp match_event(
         _ctx,
         %{type: :side_effect, kind: ek, payload: payload},
         {:side_effect, ek},
         _command_id
       )
       when is_atom(ek),
       do: {:ok, payload}

  defp match_event(
         _ctx,
         %{type: :workflow_log, level: level, message: message} = event,
         {:workflow_log, level, message, metadata},
         _command_id
       ) do
    if Map.get(event, :metadata, []) == metadata, do: {:ok, :ok}, else: :mismatch
  end

  defp match_event(
         ctx,
         %{type: :activity_scheduled, mfa: {emod, efun, _ja}},
         {:activity, {lmod, lfun, _la}, _opts},
         command_id
       )
       when emod == lmod and efun == lfun do
    replay_activity_terminal(ctx, ctx.cursor + 1, emod, efun, command_id)
  end

  defp match_event(
         _ctx,
         %{type: :activity_completed, mfa: {emod, efun, _ja}, payload: payload},
         {:activity, {lmod, lfun, _la}, _opts},
         _command_id
       )
       when emod == lmod and efun == lfun,
       do: {:ok, payload}

  defp match_event(
         _ctx,
         %{type: :signal_received, name: ename, payload: payload},
         {:await_signal, lname, _opts},
         _command_id
       )
       when ename == lname and not is_list(lname),
       do: {:ok, payload}

  defp match_event(
         ctx,
         %{type: :signal_awaited, name: name} = event,
         {:await_signal, name, _opts},
         command_id
       ) do
    timeout_timer_id = Map.get(event, :timeout_timer_id)

    case history_event(ctx, ctx.cursor + 1) do
      %{type: :signal_received, name: winner, payload: payload} = event ->
        if SignalWait.matches?(name, winner) and command_matches?(event, command_id),
          do: {:ok, SignalWait.result(name, winner, payload), 2},
          else: :mismatch

      %{type: :timer_fired, timer_id: ^timeout_timer_id} = event
      when not is_nil(timeout_timer_id) ->
        if command_matches?(event, command_id), do: {:ok, :timeout, 2}, else: :mismatch

      # Offline replay must never read a live mailbox.
      nil
      when not is_durable_journal(ctx.journal) and
             not (is_list(name) and ctx.journal == Continuum.Runtime.Journal.InMemory) ->
        :pending

      nil ->
        case ctx.journal.resolve_signal_await(
               ctx.instance,
               ctx.run_id,
               event,
               ctx.lease_token
             ) do
          {:ok, payload, winner} ->
            Telemetry.execute([:continuum, :signal, :received], %{}, %{
              run_id: ctx.run_id,
              signal_name: winner.name
            })

            {:ok, SignalWait.result(name, winner.name, payload), 2}

          {:timeout, _winner_event} ->
            {:ok, :timeout, 2}

          :none ->
            :pending
        end

      _other ->
        :mismatch
    end
  end

  defp match_event(ctx, %{type: :timer_started, timer_id: timer_id}, {:timer, _ms}, command_id) do
    case history_event(ctx, ctx.cursor + 1) do
      %{type: :timer_fired, timer_id: ^timer_id} = event ->
        if command_matches?(event, command_id), do: {:ok, :ok, 2}, else: :mismatch

      nil ->
        :pending

      _other ->
        :mismatch
    end
  end

  defp match_event(_ctx, %{type: :timer_fired}, {:timer, _ms}, _command_id), do: {:ok, :ok}

  defp match_event(
         ctx,
         %{type: :compensation_scheduled, target_activity_id: etid},
         {:compensation, ltid, _mfa},
         command_id
       )
       when etid == ltid do
    case history_event(ctx, ctx.cursor + 1) do
      %{type: :compensation_completed, target_activity_id: ^etid, result: result} = event ->
        if command_matches?(event, command_id), do: {:ok, {:ok, result}, 2}, else: :mismatch

      %{type: :compensation_failed, target_activity_id: ^etid, error: error} = event ->
        if command_matches?(event, command_id), do: {:ok, {:error, error}, 2}, else: :mismatch

      nil ->
        :pending

      _other ->
        :mismatch
    end
  end

  defp match_event(
         _ctx,
         %{type: :compensation_completed, target_activity_id: etid, result: result},
         {:compensation, ltid, _mfa},
         _command_id
       )
       when etid == ltid,
       do: {:ok, {:ok, result}}

  defp match_event(
         _ctx,
         %{type: :compensation_failed, target_activity_id: etid, error: error},
         {:compensation, ltid, _mfa},
         _command_id
       )
       when etid == ltid,
       do: {:ok, {:error, error}}

  # The command_id cannot distinguish two different child workflows started at
  # the same call site (the command base hashes the constant :child), so the
  # journaled workflow module and input hash are compared here — mirroring the
  # snapshot path, which already validates the workflow via the step shape.
  defp match_event(
         _ctx,
         %{type: :child_started, child_run_id: child_run_id} = event,
         {:start_child, workflow, input, _opts},
         _command_id
       ) do
    if Map.get(event, :workflow) == workflow and
         Map.get(event, :input_hash) == hash_term(input) do
      {:ok, child_run_id}
    else
      :mismatch
    end
  end

  defp match_event(
         _ctx,
         %{type: :child_completed, child_run_id: ecid, result: result},
         {:await_child, lcid},
         _command_id
       )
       when ecid == lcid,
       do: {:ok, result}

  defp match_event(
         _ctx,
         %{type: :child_failed, child_run_id: ecid, error: error},
         {:await_child, lcid},
         _command_id
       )
       when ecid == lcid,
       do: {:ok, {:error, error}}

  defp match_event(
         _ctx,
         %{type: :child_cancelled, child_run_id: ecid},
         {:await_child, lcid},
         _command_id
       )
       when ecid == lcid,
       do: {:ok, {:error, :child_cancelled}}

  defp match_event(_ctx, _, _, _), do: :mismatch

  defp replay_activity_terminal(ctx, cursor, emod, efun, command_id) do
    case history_event(ctx, cursor) do
      %{type: :activity_completed, mfa: {^emod, ^efun, _}, payload: payload} = event ->
        if command_matches?(event, command_id),
          do: {:ok, payload, cursor - ctx.cursor + 1},
          else: :mismatch

      %{type: :activity_failed, mfa: {^emod, ^efun, _}, error: error} = event ->
        if command_matches?(event, command_id) do
          case history_event(ctx, cursor + 1) do
            %{type: :activity_retry_scheduled, mfa: {^emod, ^efun, _}} = retry ->
              if command_matches?(retry, command_id),
                do: replay_activity_terminal(ctx, cursor + 2, emod, efun, command_id),
                else: :mismatch

            _ ->
              {:ok, {:error, error}, cursor - ctx.cursor + 1}
          end
        else
          :mismatch
        end

      nil ->
        :pending

      _other ->
        :mismatch
    end
  end

  defp assign_command_id(ctx, base) do
    counts = ctx.command_counts || %{}
    ordinal = Map.get(counts, base, 0)
    command_id = Tuple.insert_at(base, tuple_size(base), ordinal)
    {%{ctx | command_counts: Map.put(counts, base, ordinal + 1)}, command_id}
  end

  defp line_command_base(ctx, effect, line) do
    {type, shape} = effect_shape(effect)
    {type, ctx.workflow_module, nil, line, hash_term(shape)}
  end

  defp side_effect_command_base(ctx, {:side_effect, kind}, producer) do
    {:side_effect, kind, producer_fingerprint(producer), hash_term(ctx.workflow_module)}
  end

  # Anonymous functions carry per-compilation artifacts (generated name,
  # index, uniq) that shift whenever unrelated code in the defining module
  # changes — including those in the fingerprint would kill every in-flight
  # run replaying through the site on any redeploy of a helper module. The
  # call-site ordinal already disambiguates multiple side_effect calls;
  # identity only needs the defining module and arity.
  defp producer_fingerprint(fun) do
    info = :erlang.fun_info(fun)

    name =
      case Keyword.fetch!(info, :type) do
        :external -> Keyword.fetch!(info, :name)
        :local -> :anonymous
      end

    {
      Keyword.fetch!(info, :module),
      name,
      Keyword.fetch!(info, :arity)
    }
  end

  defp command_matches?(event, command_id) do
    event_command_id =
      case event do
        %{command_id: value} -> value
        %{"command_id" => value} -> value
        _other -> nil
      end

    case event_command_id do
      nil -> true
      ^command_id -> true
      _other -> false
    end
  end

  defp effect_shape({:side_effect, kind}), do: {:side_effect, kind}
  defp effect_shape({:activity_map, shape}), do: {:activity_map, shape}
  defp effect_shape({:workflow_log, level, message, []}), do: {:workflow_log, {level, message}}

  defp effect_shape({:workflow_log, level, message, metadata}),
    do: {:workflow_log, {level, message, metadata}}

  defp effect_shape({:activity, {mod, fun, args}, _opts}) do
    {:activity, {mod, fun, length(args || [])}}
  end

  defp effect_shape({:await_signal, name, _opts}), do: {:await_signal, name}
  defp effect_shape({:timer, _ms}), do: {:timer, :timer}
  defp effect_shape({:compensation, target_id, _mfa}), do: {:compensation, target_id}
  defp effect_shape({:start_child, workflow, _input, _opts}), do: {:start_child, workflow}
  defp effect_shape({:await_child, child_run_id}), do: {:await_child, child_run_id}

  defp snapshot_step(ctx, cursor) do
    case Map.get(ctx.snapshot_steps || %{}, cursor) do
      nil -> :none
      step -> {:ok, step}
    end
  end

  defp snapshot_step_matches?(step, {:start_child, _workflow, input, _opts} = effect) do
    shape_matches?(step, effect) and
      case Map.get(step, :input_hash) do
        nil -> true
        hash -> hash == hash_term(input)
      end
  end

  defp snapshot_step_matches?(step, {:await_signal, names, opts} = effect) when is_list(names) do
    shape_matches?(step, effect) and step.advance_by == 2 and
      case Map.get(step, :result) do
        {name, _payload} -> name in names
        :timeout -> Keyword.has_key?(opts, :timeout)
        _ -> false
      end
  end

  defp snapshot_step_matches?(step, effect), do: shape_matches?(step, effect)

  defp shape_matches?(step, effect) do
    {effect_type, shape} = effect_shape(effect)
    Map.get(step, :effect_type) == effect_type and Map.get(step, :shape) == shape
  end

  defp history_event(ctx, cursor) do
    Context.history_event(ctx, cursor)
  end

  defp hash_term(term) do
    term
    |> :erlang.term_to_binary([:deterministic])
    |> then(&:crypto.hash(:sha256, &1))
    |> Base.encode16(case: :lower)
  end

  defp validate_log!(level, message, metadata) do
    unless Keyword.keyword?(metadata) do
      raise ArgumentError,
            "workflow log metadata must be a keyword list, got: #{inspect(metadata)}"
    end

    Continuum.DurableTerm.validate!(metadata, :log_metadata)
    validate_log!(level, message)
  end

  defp validate_log!(level, message) do
    unless level in [:debug, :info, :notice, :warning, :error, :critical, :alert, :emergency] do
      raise ArgumentError, "invalid workflow log level: #{inspect(level)}"
    end

    unless is_binary(message) do
      raise ArgumentError, "workflow log message must be a binary, got: #{inspect(message)}"
    end

    if byte_size(message) > 16_384 do
      raise ArgumentError, "workflow log message exceeds 16 KiB"
    end

    :ok
  end

  defp activity_policy(mod, args, opts) do
    metadata = activity_metadata(mod)
    module_policy = Map.get(metadata, :policy)

    retry =
      Keyword.get(
        opts,
        :retry,
        if(module_policy,
          do: Continuum.Activity.Policy.retry_options(module_policy),
          else: metadata[:retry] || [max_attempts: 1]
        )
      )

    timeout =
      Keyword.get(
        opts,
        :timeout,
        if(module_policy,
          do: module_policy.timeout_ms,
          else: metadata[:timeout] || {:seconds, 30}
        )
      )

    idempotency_key = idempotency_key(mod, args, opts)

    Continuum.Activity.Policy.normalize!(
      retry: retry,
      timeout: timeout,
      context: Map.get(metadata, :context?, false),
      heartbeat_timeout:
        Keyword.get(
          opts,
          :heartbeat_timeout,
          Map.get(module_policy || %{}, :heartbeat_timeout_ms)
        ),
      idempotency_key: idempotency_key
    )
  end

  defp signal_clock(%{journal: journal, instance: instance}, names)
       when is_list(names) and is_durable_journal(journal),
       do: SQL.now(instance.repo)

  defp signal_clock(_ctx, _name), do: DateTime.utc_now()

  defp signal_timeout(ctx, name, opts) do
    case Keyword.fetch(opts, :timeout) do
      {:ok, timeout} ->
        ms = duration_to_ms(timeout)

        fires_at =
          signal_clock(ctx, name)
          |> SQL.add_utc(ms, :millisecond)
          |> DateTime.truncate(:microsecond)

        %{
          timeout_ms: ms,
          timeout_timer_id: Ecto.UUID.generate(),
          timeout_at: fires_at
        }

      :error ->
        %{}
    end
  end

  defp idempotency_key(mod, args, opts) do
    Keyword.get_lazy(opts, :idempotency_key, fn ->
      if function_exported?(mod, :idempotency_key, 1), do: mod.idempotency_key(args), else: nil
    end)
  end

  defp activity_metadata(mod) do
    # A worker may be the first process to run the module on a fresh node.
    # Read its context and progress policy before persisting the task.
    if Code.ensure_loaded?(mod) and function_exported?(mod, :__continuum_activity__, 0),
      do: mod.__continuum_activity__(),
      else: %{}
  end

  defp activity_context?(mod), do: Map.get(activity_metadata(mod), :context?, false)

  defp activity_queue(mod, opts) do
    opts
    |> Keyword.get(:queue, Map.get(activity_metadata(mod), :queue, "default"))
    |> normalize_activity_queue!()
  end

  defp activity_priority(mod, opts) do
    case Keyword.get(opts, :priority, Map.get(activity_metadata(mod), :priority, 0)) do
      priority when is_integer(priority) ->
        priority

      priority ->
        raise ArgumentError, "activity priority must be an integer, got: #{inspect(priority)}"
    end
  end

  defp normalize_activity_queue!(queue) when is_atom(queue),
    do: queue |> Atom.to_string() |> normalize_activity_queue!()

  defp normalize_activity_queue!(queue)
       when is_binary(queue) and byte_size(queue) > 0 and byte_size(queue) <= 128,
       do: queue

  defp normalize_activity_queue!(queue) do
    raise ArgumentError,
          "activity queue must be a non-empty atom/string of at most 128 bytes, got: #{inspect(queue)}"
  end

  # A stub stands in for the activity body only. It is resolved *after* the
  # command id has been assigned and *before* the result is journaled, so a
  # stubbed run produces the same command identity and the same event shape as
  # a real one — the history a stubbed test writes is a history production
  # could have written.
  defp run_inline_activity(ctx, mod, fun, args) do
    case Continuum.Runtime.ActivityStubs.fetch(ctx.activity_stubs, mod, fun, args) do
      {:ok, stub} -> Continuum.Runtime.ActivityStubs.invoke!(stub, args)
      :error -> apply(mod, fun, inline_activity_args(mod, args, ctx))
    end
  end

  defp inline_activity_args(mod, args, ctx) do
    if activity_context?(mod),
      do: [Continuum.Activity.Context.inline(ctx) | args],
      else: args
  end

  defp duration_to_ms({:seconds, n}), do: n * 1_000
  defp duration_to_ms({:minutes, n}), do: n * 60 * 1_000
  defp duration_to_ms({:hours, n}), do: n * 60 * 60 * 1_000
  defp duration_to_ms(ms) when is_integer(ms), do: ms

  defp pending_reason(%{type: :activity_scheduled} = event) do
    {:activity_pending, Map.get(event, :task_id)}
  end

  defp pending_reason(%{type: :timer_started} = event) do
    {:timer_pending, Map.get(event, :timer_id)}
  end

  defp pending_reason(%{type: :signal_awaited} = event) do
    {:awaiting_signal, Map.get(event, :name)}
  end

  defp pending_reason(%{type: :compensation_scheduled} = event) do
    {:compensation_pending, Map.get(event, :target_activity_id)}
  end

  defp pending_reason(event), do: {:pending, Map.get(event, :type)}

  defp raise_not_in_workflow(effect) do
    raise Continuum.NotInWorkflowError,
          "effect #{inspect(effect)} called outside a workflow process"
  end
end
