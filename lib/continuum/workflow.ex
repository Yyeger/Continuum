defmodule Continuum.Workflow do
  @moduledoc """
  Defines a durable workflow.

      defmodule MyApp.OrderFlow do
        use Continuum.Workflow, version: 1, retention: {:days, 30}

        def run(%{order_id: id, items: items}) do
          {:ok, validated} = activity Validation.check(items)
          {:ok, _charge}   = activity Payments.charge(id, validated.total),
                                      retry: [max_attempts: 5, backoff: :exponential]

          case await signal(:fraud_review, timeout: hours(24)) do
            :approved -> activity Fulfillment.ship(id)
            :rejected -> {:error, :rejected}
            :timeout  -> activity Fulfillment.ship(id)
          end
        end
      end

  ## Determinism

  Every public and private function in the module is scanned at compile
  time by `Continuum.AstCheck`. Calls that are known to be non-deterministic
  (`DateTime.utc_now/0`, `:rand.uniform/0`, `IO.puts/1`, ETS access, …) are
  compile errors with a remediation hint.

  See `Continuum.AstCheck.forbidden_calls/0` for the denylist and the
  `:trusted_modules` config knob for extending the allowlist.

  ## Versioning

  The module's AST is hashed at compile time and exposed through
  `__continuum_workflow__/0`. Each Postgres run stores that hash on start so
  drift can be surfaced. As of v0.3, callers may pass `workflow: LogicalModule`
  to `use Continuum.Workflow` to register a concrete module as a hash-specific
  entrypoint for a logical workflow.
  """

  @doc """
  Expose the latest business value for a named read via `Continuum.query/3`.

      set_query(:order_status, :awaiting_review)
      decision = await signal(:review)
      set_query(:order_status, decision)

  The last call before replay completes, suspends or continues wins. An
  `after` block unwinding a suspension or continuation cannot change that
  answer. The value expression runs in ordinary workflow code and must be
  deterministic. This function always returns `:ok`. It emits no journal
  event, runs no callback and cannot tell the workflow if it is being queried.
  """
  @doc since: "0.10.0"
  @spec set_query(atom(), term()) :: :ok
  def set_query(name, value) when is_atom(name) and not is_nil(name) do
    case Continuum.Runtime.Context.get() do
      nil ->
        raise Continuum.NotInWorkflowError, "set_query/2 requires a workflow"

      %{query_name: ^name, suspending: nil} = ctx ->
        Continuum.Runtime.Context.put(%{ctx | query_answer: {:ok, value}})

      _ ->
        :ok
    end

    :ok
  end

  @doc """
  Macro: schedule an activity. The result is journaled on first execution
  and replayed on resume.

      activity Payments.charge(order_id, amount)
      activity Payments.charge(order_id, amount), retry: [max_attempts: 5]
  """
  defmacro activity(call, opts \\ [])

  defmacro activity({{:., _, [{:__aliases__, _, _} = mod_alias, fun]}, _, args}, opts) do
    command =
      command_base(
        __CALLER__,
        :activity,
        {Macro.expand(mod_alias, __CALLER__), fun, length(args || [])}
      )

    quote do
      Continuum.Runtime.Effect.run(
        {:activity, {unquote(mod_alias), unquote(fun), unquote(args)}, unquote(opts)},
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  defmacro activity({{:., _, [mod, fun]}, _, args}, opts) do
    command = command_base(__CALLER__, :activity, {mod, fun, length(args || [])})

    quote do
      Continuum.Runtime.Effect.run(
        {:activity, {unquote(mod), unquote(fun), unquote(args)}, unquote(opts)},
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Macro: schedule several activities at once and wait for all of them.

      [quote_a, quote_b] = activity_all([Pricing.quote(a), Pricing.quote(b)])

  Results come back in the order the activities were declared, regardless of
  the order they finish in. Each element is exactly what the corresponding
  `activity/2` call would have returned, so a failed activity contributes an
  `{:error, reason}` entry and the rest of the batch is unaffected. There is
  deliberately no `mode:` option: a partial failure is an ordinary value you
  pattern-match, not a control-flow mode.

      case activity_all([Pricing.quote(a), Inventory.reserve(b)]) do
        [{:ok, price}, {:ok, hold}] -> ship(price, hold)
        results -> {:error, Enum.filter(results, &match?({:error, _}, &1))}
      end

  The argument must be a **literal list of activity calls** written at the call
  site: each element's `{module, function, arity}` is part of the batch's
  command identity, computed at macro expansion, so it cannot come from a
  variable.

  Batch members take no per-activity options in v0.8 — including `compensate:`.
  Use sequential `activity/2` calls when a step needs a compensation.
  """
  @doc since: "0.8.0"
  defmacro activity_all(calls) do
    items = parse_activity_batch!(calls, __CALLER__)
    command = command_base(__CALLER__, :activity_batch, Enum.map(items, & &1.shape))

    quote do
      Continuum.Runtime.Effect.run_all(
        unquote(Enum.map(items, & &1.mfa)),
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Map a runtime list through a unary activity with bounded parallel scheduling.

      activity_map(orders, &Shipping.ship/1, concurrency: 8, key: :id)

  The activity must be a static `&Module.function/1` capture. `:concurrency`
  is required (1–1,000). Members are scheduled in windows of that size; the
  next window starts only after all members of the current window terminate.
  Results preserve input order, and failures are `{:error, reason}` entries.
  Automatic retries keep their window slot until the member terminates.

  Inputs must be a durable list. An empty list returns `[]` and still records
  membership. By default positions identify members, so duplicate values are
  distinct work. `key: :field` additionally requires unique durable values in
  that field of each input map. Input, order, keys, and concurrency changes
  during replay are drift errors, including changes in unscheduled windows.

  Node and queue limits still apply and can lower actual concurrency. Run
  cancellation discards outstanding tasks and prevents later windows. Manual
  member retry and per-member compensation are not supported, as with
  `activity_all/1`. For very large lists, use workflow continuations between
  maps to bound accumulated history and result memory.
  """
  defmacro activity_map(items, activity, opts) do
    {mod, fun} = parse_map_activity!(activity, __CALLER__)
    command = command_base(__CALLER__, :activity_map, {mod, fun, 1})

    quote do
      Continuum.Runtime.Effect.run_map(
        unquote(items),
        {unquote(mod), unquote(fun)},
        unquote(opts),
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Wait for the oldest matching signal and return {name, payload}, or :timeout.

      await_any([:paid, :cancelled, :failed], timeout: minutes(10))

  Supply a nonempty list of distinct signal atoms. The optional timeout
  in milliseconds is shared by all candidates. Other signals stay queued.
  Replay returns the recorded outcome without consulting the mailbox.
  """
  @doc since: "0.12.0"
  defmacro await_any(names, opts \\ []) do
    command = command_base(__CALLER__, :await_any, :signals)

    quote do
      Continuum.Runtime.Effect.run(
        {:await_any, unquote(names), unquote(opts)},
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Macro: wait for an external signal, optionally with a timeout.

      await signal(:approved)
      await signal(:approved, timeout: hours(24))

  Or wait for a child workflow. The shorthand accepts exactly
  `child Mod.run(input)`; use `start_child/3` for other setup shapes.

      await child MyApp.AuditFlow.run(%{batch_id: id})
  """
  defmacro await({:signal, _, args}) do
    {name, opts} = parse_signal_args(args)
    command = command_base(__CALLER__, :await_signal, name)

    quote do
      Continuum.Runtime.Effect.run(
        {:await_signal, unquote(name), unquote(opts)},
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  defmacro await({:child, _, [{{:., _, [mod_alias, :run]}, _, [input]}]}) do
    start_command = command_base(__CALLER__, :start_child, :child)
    await_command = command_base(__CALLER__, :await_child, :child)

    quote do
      ref =
        Continuum.Runtime.Effect.start_child(
          unquote(mod_alias),
          unquote(input),
          [],
          {:command, unquote(Macro.escape(start_command))}
        )

      Continuum.Runtime.Effect.await_child(
        ref,
        {:command, unquote(Macro.escape(await_command))}
      )
    end
  end

  defmacro await({:child, _, [_other]}) do
    raise ArgumentError,
          "`await child ...` expects exactly `await child Mod.run(input)`; " <>
            "use `start_child/3` and `await_child/1` for other child workflow shapes"
  end

  @doc """
  Macro: start a child workflow asynchronously, returning a `%Continuum.ChildRef{}`.

      ref = start_child MyApp.OrderFlow, %{order_id: id}, id: "order-\#{id}"
      # ... do other work ...
      result = await_child(ref)

  `opts` accepts `id:` to tie the child's deterministic run id to a key under
  this parent.
  """
  @doc since: "0.3.0"
  defmacro start_child(workflow, input, opts \\ []) do
    command = command_base(__CALLER__, :start_child, :child)

    quote do
      Continuum.Runtime.Effect.start_child(
        unquote(workflow),
        unquote(input),
        unquote(opts),
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Macro: suspend until a previously `start_child`-ed child terminates.

  Returns the child's result (`{:ok, _}`/`{:error, _}` term), the error on child
  failure, or `{:error, :child_cancelled}` if the child was cancelled.
  """
  @doc since: "0.3.0"
  defmacro await_child(ref) do
    command = command_base(__CALLER__, :await_child, :child)

    quote do
      Continuum.Runtime.Effect.await_child(
        unquote(ref),
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc false
  defmacro child(_call) do
    raise "`child` is only valid in the `await child Mod.run(args)` form"
  end

  @doc """
  Macro: tail-call continuation — complete this run and start a fresh one on the
  same workflow with new input.

      def run(%{cycles_done: n} = state) do
        activity Billing.charge(state.customer_id)
        timer(days(30))

        if n >= 11 do
          {:ok, :year_complete}
        else
          continue_as_new(%{state | cycles_done: n + 1})
        end
      end

  The current run is marked `completed` with `result: {:continued, next_run_id}`;
  a new run starts with the given input, sharing the chain's `correlation_id`,
  `namespace`, and `attributes`. Use it to keep history bounded for
  long-running / cron-style workflows.

  Children started but not yet awaited when the run continues are re-parented
  to the successor so cancelling the chain still cascades into them. The
  successor cannot *await* them, however — their `child_started` events live in
  the predecessor's history. Await every child you need a result from before
  calling `continue_as_new/1`.
  """
  @doc since: "0.3.0"
  defmacro continue_as_new(input) do
    command = command_base(__CALLER__, :continue_as_new, :continue_as_new)

    quote do
      Continuum.Runtime.Effect.continue_as_new(
        unquote(input),
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Macro: durable timer.

      timer(hours(24))
  """
  defmacro timer(duration) do
    command = command_base(__CALLER__, :timer, :timer)

    quote do
      Continuum.Runtime.Effect.run(
        {:timer, unquote(duration)},
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Macro: run the compensation of one successful compensated activity.

      {:ok, charge} = activity Payments.charge(id, total), compensate: {Payments, :refund, [id]}
      # ...
      compensate(charge)

  Takes the `%Continuum.ActivityRef{}` (or `{:ok, ref}`) returned by a compensated
  `activity/2` call, schedules its compensation MFA through the activity worker,
  and removes it from the pending compensation set so a later `compensate_all/0`
  cannot run it twice. Returns `{:ok, result}` or, if the compensation fails
  terminally, `{:error, reason}` — the run continues either way.
  """
  @doc since: "0.3.0"
  defmacro compensate(ref) do
    command = command_base(__CALLER__, :compensate, :compensate)

    quote do
      Continuum.Runtime.Effect.compensate(
        unquote(ref),
        {:command, unquote(Macro.escape(command))}
      )
    end
  end

  @doc """
  Macro: run all pending compensations in LIFO order (most-recent first).

      rescue
        e ->
          compensate_all()
          reraise e, __STACKTRACE__

  Each successful compensated activity that has not already been compensated by
  `compensate/1` is rolled back, newest first. Returns `:ok`.
  """
  @doc since: "0.3.0"
  defmacro compensate_all do
    quote do
      compensate_all([])
    end
  end

  @doc since: "0.4.0"
  defmacro compensate_all(opts) do
    command = command_base(__CALLER__, :compensate_all, :compensate_all)

    quote do
      Continuum.Runtime.Effect.compensate_all(
        {:command, unquote(Macro.escape(command))},
        unquote(opts)
      )
    end
  end

  @doc "Returns a duration in milliseconds."
  defmacro seconds(n), do: quote(do: unquote(n) * 1_000)
  defmacro minutes(n), do: quote(do: unquote(n) * 60 * 1_000)
  defmacro hours(n), do: quote(do: unquote(n) * 60 * 60 * 1_000)
  defmacro days(n), do: quote(do: unquote(n) * 24 * 60 * 60 * 1_000)

  @doc false
  def normalize_retention!(:infinity), do: :infinity

  def normalize_retention!({unit, amount})
      when unit in [:milliseconds, :seconds, :minutes, :hours, :days] and
             is_integer(amount) and amount >= 0 do
    multiplier =
      case unit do
        :milliseconds -> 1
        :seconds -> 1_000
        :minutes -> 60_000
        :hours -> 3_600_000
        :days -> 86_400_000
      end

    amount * multiplier
  end

  def normalize_retention!(milliseconds) when is_integer(milliseconds) and milliseconds >= 0,
    do: milliseconds

  def normalize_retention!(retention) do
    raise ArgumentError,
          "expected workflow :retention to be :infinity, a non-negative millisecond " <>
            "integer, or {:days | :hours | :minutes | :seconds | :milliseconds, n}, got: " <>
            inspect(retention)
  end

  # ---------------------------------------------------------------------------

  defmacro __using__(opts) do
    version = Keyword.get(opts, :version, 1)

    signal_contracts =
      opts
      |> Keyword.get(:signals)
      |> Continuum.SignalContract.normalize_declarations!(__CALLER__)

    retention =
      opts
      |> Keyword.get(:retention, {:days, 30})
      |> normalize_retention!()

    logical_workflow = Keyword.get(opts, :workflow, Keyword.get(opts, :logical_workflow))

    snapshot_threshold =
      case Keyword.fetch(opts, :snapshot_threshold) do
        {:ok, threshold} -> Continuum.Runtime.Snapshotter.normalize_threshold!(threshold)
        :error -> nil
      end

    quote do
      require Continuum

      import Continuum.Workflow,
        only: [
          set_query: 2,
          activity: 1,
          activity: 2,
          activity_all: 1,
          activity_map: 3,
          await: 1,
          await_any: 1,
          await_any: 2,
          timer: 1,
          compensate: 1,
          compensate_all: 0,
          compensate_all: 1,
          start_child: 2,
          start_child: 3,
          await_child: 1,
          child: 1,
          continue_as_new: 1,
          seconds: 1,
          minutes: 1,
          hours: 1,
          days: 1,
          signal: 1,
          signal: 2
        ]

      @on_definition Continuum.Workflow.OnDef
      @before_compile Continuum.Workflow.BeforeCompile

      @continuum_workflow_version unquote(version)
      @continuum_workflow_retention unquote(retention)
      @continuum_logical_workflow unquote(logical_workflow)
      @continuum_snapshot_threshold unquote(snapshot_threshold)
      @continuum_signal_contracts unquote(Macro.escape(signal_contracts))
      Module.register_attribute(__MODULE__, :continuum_patch_sites, accumulate: true)
      Module.register_attribute(__MODULE__, :continuum_activity_sites, accumulate: true)
      Module.register_attribute(__MODULE__, :continuum_compensate_all_sites, accumulate: true)
    end
  end

  @doc false
  defmacro signal(name) do
    quote do
      {:signal, unquote(name), []}
    end
  end

  @doc false
  defmacro signal(name, opts) do
    quote do
      {:signal, unquote(name), unquote(opts)}
    end
  end

  defp parse_signal_args([name]), do: {name, []}
  defp parse_signal_args([name, opts]), do: {name, opts}

  defp parse_map_activity!(
         {:&, _, [{:/, _, [{{:., _, [mod, fun]}, _, []}, 1]}]},
         caller
       )
       when is_atom(fun) do
    mod = Macro.expand(mod, caller)

    if is_atom(mod),
      do: {mod, fun},
      else: raise(ArgumentError, "activity_map/3 requires a static &Module.function/1 capture")
  end

  defp parse_map_activity!(_other, _caller),
    do: raise(ArgumentError, "activity_map/3 requires a static &Module.function/1 capture")

  defp parse_activity_batch!(calls, caller) when is_list(calls) do
    if calls == [] do
      raise ArgumentError, "activity_all/1 expects at least one activity call"
    end

    Enum.map(calls, &parse_activity_batch_call!(&1, caller))
  end

  defp parse_activity_batch!(other, _caller) do
    raise ArgumentError,
          "activity_all/1 expects a literal list of activity calls written at the call " <>
            "site, because each element's {module, function, arity} is part of the batch's " <>
            "command identity. Got: #{Macro.to_string(other)}"
  end

  defp parse_activity_batch_call!(
         {{:., _, [{:__aliases__, _, _} = mod_alias, fun]}, _, args},
         caller
       ) do
    %{
      shape: {Macro.expand(mod_alias, caller), fun, length(args || [])},
      mfa: quote(do: {unquote(mod_alias), unquote(fun), unquote(args)})
    }
  end

  defp parse_activity_batch_call!({{:., _, [mod, fun]}, _, args}, _caller) do
    %{
      shape: {mod, fun, length(args || [])},
      mfa: quote(do: {unquote(mod), unquote(fun), unquote(args)})
    }
  end

  defp parse_activity_batch_call!(other, _caller) do
    raise ArgumentError,
          "activity_all/1 expects each element to be an activity call like " <>
            "`Payments.charge(order)`. Got: #{Macro.to_string(other)}"
  end

  defp command_base(env, type, shape) do
    {type, env.module, env.function, env.line, hash_term(shape)}
  end

  defp hash_term(term) do
    term
    |> :erlang.term_to_binary([:deterministic])
    |> then(&:crypto.hash(:sha256, &1))
    |> Base.encode16(case: :lower)
  end
end

defmodule Continuum.Workflow.OnDef do
  @moduledoc false

  @doc false
  def __on_definition__(env, _kind, name, args, guards, body) when not is_nil(body) do
    definition_ast = with_guards(guards, body)

    case Continuum.AstCheck.scan(definition_ast, env) do
      :ok ->
        :ok

      {:error, violations} ->
        arity = length(args || [])

        raise CompileError,
          file: env.file,
          line: env.line,
          description:
            "Determinism violation in #{inspect(env.module)}.#{name}/#{arity}:\n\n" <>
              Continuum.AstCheck.format(violations)
    end

    Continuum.AstCheck.check_helper_calls(definition_ast, env, name, length(args || []))

    Continuum.SignalContract.check_literal_awaits!(
      body,
      Module.get_attribute(env.module, :continuum_signal_contracts),
      env
    )

    Continuum.AstCheck.collect_compensation_sites(body, env, name, length(args || []))
    Continuum.AstCheck.check_catch_warnings(definition_ast, env, name, length(args || []))

    Continuum.AstCheck.check_dynamic_call_warnings(
      definition_ast,
      env,
      name,
      length(args || [])
    )
  end

  def __on_definition__(_env, _kind, _name, _args, _guards, _body), do: :ok

  defp with_guards([], body), do: body
  defp with_guards(guards, body), do: {:__block__, [], List.wrap(guards) ++ [body]}
end

defmodule Continuum.Workflow.BeforeCompile do
  @moduledoc false

  defmacro __before_compile__(env) do
    # Compensation coverage is a whole-module property: the compensate_all
    # call and the activities it rolls back may live in different clauses or
    # private helpers, so the check runs once over the accumulated sites.
    Continuum.AstCheck.emit_compensation_warnings(env)

    version = Module.get_attribute(env.module, :continuum_workflow_version)
    retention = Module.get_attribute(env.module, :continuum_workflow_retention)
    logical_workflow = Module.get_attribute(env.module, :continuum_logical_workflow) || env.module
    snapshot_threshold = Module.get_attribute(env.module, :continuum_snapshot_threshold)
    signal_contracts = Module.get_attribute(env.module, :continuum_signal_contracts)
    patch_sites = Module.get_attribute(env.module, :continuum_patch_sites) |> Enum.reverse()
    definitions = Continuum.CodeIdentity.pin_helpers!(env.module, env)
    hash = Continuum.CodeIdentity.hash(definitions, signal_contracts)
    generated_module = Module.concat(env.module, :"V_#{hash}")
    generated_definitions = generated_definitions(definitions, env.module, generated_module)

    metadata = %{
      module: logical_workflow,
      source_module: env.module,
      version: version,
      retention: retention,
      snapshot_threshold: snapshot_threshold,
      signals: signal_contracts,
      patch_sites: patch_sites,
      version_hash: hash
    }

    quote do
      defmodule unquote(generated_module) do
        @moduledoc false
        unquote_splicing(generated_definitions)

        @doc false
        def __continuum_workflow__ do
          %{
            module: unquote(metadata.module),
            source_module: unquote(metadata.source_module),
            entrypoint: __MODULE__,
            version: unquote(metadata.version),
            retention: unquote(Macro.escape(metadata.retention)),
            snapshot_threshold: unquote(metadata.snapshot_threshold),
            signals: unquote(Macro.escape(metadata.signals)),
            patch_sites: unquote(Macro.escape(metadata.patch_sites)),
            version_hash: unquote(metadata.version_hash)
          }
        end

        @doc false
        def __continuum_entrypoint__, do: __MODULE__
      end

      def __continuum_workflow__ do
        %{
          module: unquote(metadata.module),
          source_module: unquote(metadata.source_module),
          entrypoint: unquote(generated_module),
          version: unquote(metadata.version),
          retention: unquote(Macro.escape(metadata.retention)),
          snapshot_threshold: unquote(metadata.snapshot_threshold),
          signals: unquote(Macro.escape(metadata.signals)),
          patch_sites: unquote(Macro.escape(metadata.patch_sites)),
          version_hash: unquote(metadata.version_hash)
        }
      end

      def __continuum_entrypoint__, do: unquote(generated_module)
    end
  end

  defp generated_definitions(definitions, module, generated_module) do
    Enum.flat_map(definitions, fn {{name, _arity}, definition} ->
      case definition do
        {:v1, kind, _meta, clauses} when kind in [:def, :defp] ->
          Enum.map(clauses, &definition_ast(kind, name, &1, module, generated_module))

        _ ->
          []
      end
    end)
  end

  defp definition_ast(kind, name, {meta, args, guards, body}, module, generated_module) do
    args = rewrite_self_references(args, module, generated_module)
    guards = rewrite_self_references(guards, module, generated_module)
    body = rewrite_self_references(body, module, generated_module)

    head =
      case List.wrap(guards) do
        [] -> {name, meta, args}
        guards -> {:when, meta, [{name, meta, args} | List.flatten(guards)]}
      end

    {kind, meta, [head, [do: body]]}
  end

  defp rewrite_self_references(ast, module, generated_module) do
    Macro.prewalk(ast, fn
      ^module -> generated_module
      other -> other
    end)
  end
end
