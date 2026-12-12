defmodule Continuum do
  @moduledoc """
  OTP-native durable execution engine for Elixir.

  Continuum lets you write a multi-step business process as straight-line
  Elixir code. The process survives crashes, node restarts, and partitions:
  the engine journals each effect to Postgres and replays the workflow's
  history through the same orchestration code on resume.

  See `Continuum.Workflow` for the workflow DSL and `Continuum.Activity` for
  activities (the only place side effects are allowed inside a workflow).

  ## Public API

    * `children/1` — Postgres runtime child specs for host supervision trees
    * `drain/1`, `readiness/1`, `ready?/1`, and `drained?/1` — deployment lifecycle
    * `start/3` — start a new workflow run
    * `schedule_at/4` — durably schedule a one-shot workflow run
    * `schedule_every/4` — repeat work at a fixed UTC interval
    * `schedule_cron/4` — run work at local calendar times in a named time zone
    * `signal/3` — deliver an external signal to a running workflow
    * `cancel/2` — cancel a running workflow
    * `await/2` — block until a workflow completes (test/synchronous use)
    * `query/2` — read a named business value from one run
    * `list_runs/1` and `get_run/2` — inspect durable runs
    * `set_attributes/3` — externally update run search attributes
    * `now/0`, `uuid4/0`, `random/0`, `side_effect/1` — deterministic primitives
      callable from workflow code
    * `patched?/1` — journaled patch marker for compatible workflow changes
  """

  alias Continuum.Runtime.{Context, Effect, Instance}
  alias Continuum.Runtime.Lease.Heartbeater

  @type run_id :: binary()
  @type workflow_module :: module()
  @type input :: term()

  @doc """
  Returns runtime child specs for a Continuum instance.

  For the default instance, add these children to the host application's
  supervision tree after its Ecto repo:

      children =
        [
          MyApp.Repo
        ] ++ Continuum.children()

  Named instances additionally own their isolated PubSub, registry, and run
  supervisor:

      children =
        [
          MyApp.Repo,
          Continuum.children(name: :billing_continuum, repo: MyApp.Repo)
        ]

  `Continuum.Application` owns the default instance's Repo-independent base
  processes. `Continuum.children()` returns only its Repo-dependent runtime
  children, so it does not duplicate those process names.

  A named instance given a `:repo` uses the durable journal for that repo's
  adapter — `Continuum.Runtime.Journal.Postgres` or
  `Continuum.Runtime.Journal.SQLite` — for every run started, signalled,
  cancelled, or awaited through it; pass `:journal` to override. The default
  instance follows `config :continuum, :journal`. See the SQLite guide for
  single-node SQLite deployments.

  Child-specific options may be passed with `:workflow_modules`,
  `:activity_executor`, `:activity_max_concurrency`, `:activity_queues`, `:heartbeater`,
  `:run_supervisor`, `:activity_supervisor`, `:recovery`, `:dispatcher`, `:activity_dispatcher`,
  `:timer_wheel`, `:schedule_runner`, `:signal_router`, `:snapshotter`, and
  `:partition_maintainer`.
  Partition maintenance is disabled unless `:partition_maintainer` is `true`
  or an option list because it requires runtime DDL privileges.
  Passing `false` for a child omits it from the returned list.
  """
  @spec children(keyword()) :: [Supervisor.child_spec()]
  def children(opts \\ []) do
    Context.reject_read_only!(:children)
    opts = Continuum.Config.validate_children!(opts)
    name = Keyword.get(opts, :name, Continuum)

    activity_executor =
      if name == Continuum do
        Keyword.get(
          opts,
          :activity_executor,
          Application.get_env(:continuum, :activity_executor, :builtin)
        )
      else
        Keyword.get(opts, :activity_executor, :builtin)
      end

    instance =
      Continuum.Runtime.Instance.new(
        name: name,
        repo: opts[:repo],
        journal: opts[:journal],
        activity_executor: activity_executor,
        activity_max_concurrency:
          Keyword.get(
            opts,
            :activity_max_concurrency,
            Application.get_env(:continuum, :activity_max_concurrency, 10)
          ),
        activity_queues: Keyword.get(opts, :activity_queues, %{}),
        workflow_modules: opts[:workflow_modules],
        drain_timeout_ms: configured_drain_timeout(opts)
      )
      |> Continuum.Runtime.Instance.register()

    base_children =
      if name == Continuum do
        []
      else
        [
          Supervisor.child_spec({Phoenix.PubSub, name: instance.pubsub},
            id: {Phoenix.PubSub, instance.name}
          ),
          Supervisor.child_spec({Registry, keys: :unique, name: instance.registry},
            id: {Registry, instance.name}
          ),
          child(
            Continuum.Runtime.RunSupervisor,
            Keyword.get(opts, :run_supervisor, []),
            instance
          )
        ]
      end

    runtime_children =
      if name == Continuum and is_nil(instance.repo) do
        []
      else
        [
          child(
            Continuum.Runtime.Lease.Heartbeater,
            Keyword.get(opts, :heartbeater, []),
            instance
          ),
          activity_supervisor_child(opts, instance),
          child(Continuum.Runtime.Recovery, Keyword.get(opts, :recovery, []), instance),
          child(Continuum.Runtime.Dispatcher, Keyword.get(opts, :dispatcher, []), instance),
          child(
            Continuum.Runtime.ActivityWorker.Dispatcher,
            Keyword.get(opts, :activity_dispatcher, []),
            instance
          ),
          child(Continuum.Runtime.Snapshotter, Keyword.get(opts, :snapshotter, []), instance),
          child(Continuum.Runtime.TimerWheel, Keyword.get(opts, :timer_wheel, []), instance),
          schedule_runner_child(opts, instance),
          child(Continuum.Runtime.SignalRouter, Keyword.get(opts, :signal_router, []), instance),
          partition_maintainer_child(opts, instance),
          child(Continuum.VersionRegistry, Keyword.get(opts, :version_registry, []), instance)
        ]
      end

    (base_children ++ runtime_children)
    |> Enum.reject(&is_nil/1)
  end

  @doc """
  Drains one Continuum runtime without stopping its supervisor.

  Readiness becomes false before new run claims are paused. Locally owned
  workflow engines then get the configured heartbeater drain deadline to
  release their leases; overdue engines are stopped and fenced. Repeated calls
  are idempotent and return the same completed drain summary.

  Pass `instance: name` for a named runtime and `timeout: milliseconds` to
  override its configured `:drain_timeout_ms` for this drain.
  """
  @spec drain(keyword()) :: {:ok, map()} | {:error, term()}
  def drain(opts \\ []) do
    Context.reject_read_only!(:drain)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    Heartbeater.drain(instance, Keyword.get(opts, :timeout))
  end

  @doc """
  Returns the local lifecycle and claim-readiness state for one runtime.

  The state is one of `:ready`, `:draining`, `:drained`, `:degraded`, or
  `:not_started`. A degraded drain is not ready and reports a non-zero
  `unreleased_count` in its last drain summary.
  """
  @spec readiness(keyword()) :: Continuum.Readiness.t()
  def readiness(opts \\ []) do
    Context.reject_read_only!(:readiness)

    opts
    |> Keyword.get(:instance, Continuum)
    |> Instance.lookup()
    |> Heartbeater.readiness()
  end

  @doc "Returns true only while the local runtime accepts new run claims."
  @spec ready?(keyword()) :: boolean()
  def ready?(opts \\ []), do: readiness(opts).ready?

  @doc "Returns true after a successful bounded drain has completed."
  @spec drained?(keyword()) :: boolean()
  def drained?(opts \\ []), do: readiness(opts).drained?

  @doc """
  Start a new workflow run.

  Options include `:instance` for selecting a named Continuum instance,
  `:idempotency_key` for atomically rejecting a duplicate root start,
  `:namespace` for soft tenant scoping and optional expected-value guards,
  `:trace_context` for
  persisting an opaque W3C traceparent binary that
  observability integrations can use to link resumed run attempts, and
  `:attributes` for JSON-encodable search metadata stored on the run row.

  Inputs cross a journal boundary and must not contain PIDs, references, ports,
  or functions. `Continuum.DurableTermError` reports the path to an invalid
  nested value before the run is inserted.
  """
  @spec start(workflow_module(), input(), keyword()) :: {:ok, run_id()} | {:error, term()}
  def start(workflow_module, input, opts \\ []) do
    Context.reject_read_only!(:start)

    Continuum.Runtime.Engine.start_run(
      workflow_module,
      input,
      Keyword.delete(opts, :schedule_claim)
    )
  end

  @doc """
  Idempotently starts a workflow using the required `:idempotency_key` option.

  Keys must be nonempty UTF-8 strings of at most 255 bytes without NUL
  characters. Keys are scoped by namespace and workflow. Concurrent callers atomically
  converge on one root run and receive either `:started` or `:existing`:

      Continuum.start_unique(MyFlow, input, idempotency_key: request_id)
      #=> {:ok, run_id, :started | :existing}
  """
  @spec start_unique(workflow_module(), input(), keyword()) ::
          {:ok, run_id(), :started | :existing} | {:error, term()}
  def start_unique(workflow_module, input, opts) do
    with :ok <- validate_unique_key(:idempotency_key, Keyword.get(opts, :idempotency_key)) do
      case start(workflow_module, input, opts) do
        {:ok, run_id} -> {:ok, run_id, :started}
        {:error, {:already_started, run_id}} when is_binary(run_id) -> {:ok, run_id, :existing}
        {:error, {:already_started, pid}} when is_pid(pid) -> {:error, :already_exists}
        {:error, _reason} = error -> error
      end
    end
  end

  @doc """
  Durably schedules one workflow run at a UTC `DateTime`.

  The schedule preallocates a stable run ID and is safe to retry across runner
  crashes. Use `Continuum.Schedules.get/2` to inspect the resulting run ID and
  `Continuum.Schedules.cancel/2` before dispatch begins.
  """
  @spec schedule_at(workflow_module(), input(), DateTime.t(), keyword()) ::
          {:ok, binary()} | {:error, term()}
  def schedule_at(workflow_module, input, scheduled_at, opts \\ []) do
    Continuum.Schedules.schedule_at(workflow_module, input, scheduled_at, opts)
  end

  @doc """
  Creates a durable recurring UTC interval schedule.

  See `Continuum.RecurringSchedules.create/4` for required overlap and missed
  policies, catch-up bounds, and first-occurrence options. Inspect and manage
  the definition through `Continuum.Schedules`.
  """
  @spec schedule_every(workflow_module(), input(), pos_integer(), keyword()) ::
          {:ok, binary()} | {:error, term()}
  def schedule_every(workflow_module, input, every_ms, opts \\ []),
    do: Continuum.Schedules.every(workflow_module, input, every_ms, opts)

  @doc """
  Creates a durable five-field cron schedule in a named time zone.

      Continuum.schedule_cron(MyApp.Invoice, %{}, "0 9 1 * *",
        time_zone: "Europe/Rome", overlap: :skip, missed: :catch_up)

  See `Continuum.Schedules.cron/4` for calendar rules and downtime behavior.
  """
  @doc since: "0.11.0"
  @spec schedule_cron(workflow_module(), input(), String.t(), keyword()) ::
          {:ok, binary()} | {:error, term()}
  def schedule_cron(workflow_module, input, expression, opts \\ []),
    do: Continuum.Schedules.cron(workflow_module, input, expression, opts)

  @doc """
  Deliver a signal to a running workflow. Signal payloads must not contain
  PIDs, references, ports, or functions.
  """
  @spec signal(run_id(), atom(), term()) :: :ok | {:error, term()}
  def signal(run_id, name, payload) do
    signal(run_id, name, payload, [])
  end

  @doc """
  Deliver a signal to a running workflow, selecting a Continuum instance with
  `:instance`. Pass `namespace: expected_namespace` to reject a mismatched run
  as not found. Signal payloads follow the same durable-term restrictions as
  workflow inputs.
  """
  @spec signal(run_id(), atom(), term(), keyword()) :: :ok | {:error, term()}
  def signal(run_id, name, payload, opts) do
    Context.reject_read_only!(:signal)
    Continuum.Runtime.SignalRouter.deliver(run_id, name, payload, opts)
  end

  @doc """
  Idempotently delivers a signal using a caller-supplied delivery ID.

  Supply a nonempty UTF-8 string of at most 255 bytes without NUL characters.
  Delivery IDs are scoped to the logical `continue_as_new` chain and signal
  name, so a retried broker or HTTP message creates at most one mailbox entry.
  """
  @spec signal_unique(run_id(), atom(), term(), binary(), keyword()) ::
          {:ok, :delivered | :duplicate} | {:error, term()}
  def signal_unique(run_id, name, payload, delivery_id, opts \\ []) do
    Context.reject_read_only!(:signal_unique)

    with :ok <- validate_unique_key(:delivery_id, delivery_id) do
      Continuum.Runtime.SignalRouter.deliver_unique(run_id, name, payload, delivery_id, opts)
    end
  end

  defp validate_unique_key(:idempotency_key, nil), do: {:error, :idempotency_key_required}
  defp validate_unique_key(:delivery_id, nil), do: {:error, :delivery_id_required}

  defp validate_unique_key(field, key) do
    cond do
      is_binary(key) and byte_size(key) in 1..255 and String.valid?(key) and
          not String.contains?(key, <<0>>) ->
        :ok

      field == :idempotency_key ->
        {:error, :invalid_idempotency_key}

      true ->
        {:error, :invalid_delivery_id}
    end
  end

  @doc """
  Cancel a running workflow. Pass `namespace: expected_namespace` to reject a
  mismatched run as not found.

  Cancelling the root of a `continue_as_new` chain cancels the live tip. When
  the run's engine is alive on another reachable node, the cancel is forwarded
  to it. If the owner holds a live lease but no engine can be reached
  (partition, overload), the request is recorded durably and honored by the
  owning engine on its next lease heartbeat — the call returns
  `{:error, :owned_elsewhere}` so the caller knows cancellation is pending
  rather than complete.
  """
  @spec cancel(run_id(), keyword()) :: :ok | {:error, term()}
  def cancel(run_id, opts \\ []) do
    Context.reject_read_only!(:cancel)
    Continuum.Runtime.Engine.cancel(run_id, opts)
  end

  @doc """
  Block until the run completes. Test/synchronous use only. Pass
  `namespace: expected_namespace` to reject a mismatched run as not found.

  A durable wait follows recorded continuations. If the run disappears
  during the wait, it returns `{:error, :not_found}` even when another
  workflow has already started with the same ID and namespace.

  Failed workflows return a `%Continuum.RunFailure{}` in the result map's
  `:error` field. Diagnostic stacktraces are intentionally omitted; use
  `get_run/2` to inspect the separate `:error_stacktrace` field.
  """
  @spec await(run_id(), timeout(), keyword()) :: {:ok, map()} | {:error, term()}
  def await(run_id, timeout \\ 5_000, opts \\ []) do
    Context.reject_read_only!(:await)
    Continuum.Runtime.Engine.await(run_id, timeout, opts)
  end

  @doc """
  List durable runs with a closed, structured query spec.

  See `Continuum.Query` for supported `:where`, `:order_by`, and pagination
  options. Listing requires a durable (PostgreSQL or SQLite) Continuum instance.
  """
  @doc since: "0.8.0"
  @spec list_runs(keyword()) :: {:ok, Continuum.Page.t(Continuum.Run.t())} | {:error, term()}
  def list_runs(opts \\ []) do
    Continuum.Query.list(opts)
  end

  @doc """
  List durable runs for a named Continuum instance.
  """
  @doc since: "0.8.0"
  @spec list_runs(atom() | Continuum.Runtime.Instance.t(), keyword()) ::
          {:ok, Continuum.Page.t(Continuum.Run.t())} | {:error, term()}
  def list_runs(instance, opts) do
    Continuum.Query.list(Keyword.put(opts, :instance, instance))
  end

  @doc """
  Deprecated. Use `list_runs/1`.
  """
  @deprecated "Use Continuum.list_runs/1 instead"
  @spec query(keyword()) :: {:ok, Continuum.Page.t(Continuum.Run.t())} | {:error, term()}
  def query(opts \\ []), do: list_runs(opts)

  @doc """
  Read a named workflow value. See `query/3` and `Continuum.Workflow.set_query/2`.

      Continuum.query(run_id, :order_status)

  The legacy `query(instance, keyword_options)` form still delegates to
  `list_runs/2`. Use `list_runs/2` for new searches.
  """
  @spec query(run_id(), atom()) :: {:ok, term()} | {:error, term()}
  @spec query(atom() | Continuum.Runtime.Instance.t(), keyword()) ::
          {:ok, Continuum.Page.t(Continuum.Run.t())} | {:error, term()}
  def query(instance, opts) when is_list(opts), do: list_runs(instance, opts)
  def query(run_id, name), do: query(run_id, name, [])

  @doc """
  Replay one physical run read-only and return its last `set_query/2` value.
  Returns `{:error, :query_not_found}` when replay has not reached that name.
  Returns `{:error, :incomplete_history}` for a gap in history or when
  replay of a completed run stops at a pending effect.
  Uses the stored version, stops at pending effects and never follows a
  continuation. The caller must authorize access to the returned business data.

  Use `:instance` to choose a runtime and `:namespace` to restrict access.
  A configured repo selects durable storage. For tests, explicitly pass
  `journal: Continuum.Runtime.Journal.InMemory` to read an in-memory run.
  Set `snapshot: false` to replay from events alone. Limits default to
  2,000 events, 8 MiB history, 64 KiB per payload or answer and 2 seconds.
  See `Continuum.Observer.replay_report/2` for limit options and hard caps.
  """
  @doc since: "0.10.0"
  @spec query(run_id(), atom(), keyword()) :: {:ok, term()} | {:error, term()}
  def query(run_id, name, opts), do: Continuum.WorkflowQuery.run(run_id, name, opts)

  @doc """
  Load one durable run by id. Pass `namespace: expected_namespace` to reject a
  mismatched run as not found.
  """
  @spec get_run(run_id(), keyword()) ::
          {:ok, Continuum.Run.t()} | {:error, :not_found | term()}
  def get_run(run_id, opts \\ []) do
    Continuum.Query.get_run(run_id, opts)
  end

  @doc """
  Merge JSON-encodable search attributes into a durable run row. Pass
  `namespace: expected_namespace` to reject a mismatched run as not found.

  This is external metadata. It is not journaled and workflow code cannot read
  it during replay.
  """
  @spec set_attributes(run_id(), map(), keyword()) :: :ok | {:error, term()}
  def set_attributes(run_id, attributes, opts \\ []) do
    Continuum.Query.set_attributes(run_id, attributes, opts)
  end

  # ---------------------------------------------------------------------------
  # Deterministic primitives — callable only from inside a workflow process.
  # Each consults the journal first; on first execution journals the value;
  # on replay returns the journaled value.
  # ---------------------------------------------------------------------------

  @doc """
  The current wall-clock time, journaled and replayed deterministically.
  """
  defmacro now do
    command = command_base(__CALLER__, :now)

    quote do
      Continuum.Runtime.Effect.run(
        {:side_effect, :now},
        {:command, unquote(Macro.escape(command)), &DateTime.utc_now/0}
      )
    end
  end

  @doc """
  The current UTC date, journaled and replayed deterministically.
  """
  defmacro today do
    command = command_base(__CALLER__, :today)

    quote do
      Continuum.Runtime.Effect.run(
        {:side_effect, :today},
        {:command, unquote(Macro.escape(command)), &Date.utc_today/0}
      )
    end
  end

  @doc """
  A v4 UUID, journaled and replayed deterministically.
  """
  defmacro uuid4 do
    command = command_base(__CALLER__, :uuid4)

    quote do
      Continuum.Runtime.Effect.run(
        {:side_effect, :uuid4},
        {:command, unquote(Macro.escape(command)), &Continuum.__generate_uuid4__/0}
      )
    end
  end

  @doc """
  A pseudo-random float in [0, 1), journaled and replayed deterministically.
  """
  defmacro random do
    command = command_base(__CALLER__, :random)

    quote do
      Continuum.Runtime.Effect.run(
        {:side_effect, :random},
        {:command, unquote(Macro.escape(command)), &:rand.uniform_real/0}
      )
    end
  end

  @doc """
  General-purpose escape hatch for an impure read whose result must be
  journaled and replayed.

  The function is called once on first execution; its return value is
  journaled and returned on every subsequent replay. Return values must be
  replay-safe across processes and nodes. PIDs, references, ports, and
  functions are rejected recursively with a path-aware
  `Continuum.DurableTermError`.

  This is a macro so Continuum can capture the source call site for a stable
  command identity. Workflow modules that `use Continuum.Workflow` already
  require `Continuum`; other modules must `require Continuum` before calling it.

  > #### Helper-module caveat {: .warning}
  >
  > Command identity includes the call site's module and line. Inside a
  > *workflow* module that is safe: any edit changes the version hash and
  > in-flight runs keep resuming through the old version's entrypoint. A
  > `Continuum.Pure` helper module has no such protection — editing a helper
  > so that a `side_effect` call moves to a different line changes its command
  > identity and in-flight runs replaying through it raise
  > `Continuum.ReplayDriftError` on the next deploy. Prefer keeping
  > `side_effect` calls in the workflow module itself.
  """
  defmacro side_effect(fun) do
    command = command_base(__CALLER__, :user)

    quote do
      Continuum.__side_effect__(
        unquote(fun),
        unquote(Macro.escape(command))
      )
    end
  end

  @doc false
  @spec __side_effect__((-> term()), term()) :: term()
  def __side_effect__(fun, command_base) when is_function(fun, 0) do
    Effect.run({:side_effect, :user}, {:command, command_base, fun})
  end

  @doc """
  Emit one replay-safe workflow log breadcrumb.

  The log event is journaled at its command site. Logger and telemetry emit
  only when the event is first appended at the live tail, never while replaying
  committed history. Messages must be binaries of at most 16 KiB.

      Continuum.log(:info, "payment accepted")
  """
  defmacro log(level, message) do
    command = command_base(__CALLER__, :workflow_log)

    quote do
      Continuum.__log__(
        unquote(level),
        unquote(message),
        [],
        unquote(Macro.escape(command))
      )
    end
  end

  @doc """
  Emit a replay-safe workflow log breadcrumb with structured metadata.

      Continuum.log(:info, "payment accepted", order_id: order.id, cents: total)

  Metadata is a keyword list. It is journaled with the event, passed to
  `Logger` alongside Continuum's own `continuum_*` keys, and included in the
  `[:continuum, :workflow, :log]` telemetry measurement metadata.

  Because it is journaled, metadata must survive the journal: values are
  validated with `Continuum.DurableTerm`, so a PID, reference, port, or
  function is rejected at the call rather than silently written and
  meaningless on replay. Metadata is also part of what replay matches, exactly
  as the message already is — changing it on a run in flight is drift, not a
  silent no-op.

  A `log/2` call journals the same event it always did: the metadata key is
  omitted entirely when the list is empty, so existing histories and golden
  fixtures are unaffected.
  """
  @doc since: "0.8.0"
  defmacro log(level, message, metadata) do
    command = command_base(__CALLER__, :workflow_log)

    quote do
      Continuum.__log__(
        unquote(level),
        unquote(message),
        unquote(metadata),
        unquote(Macro.escape(command))
      )
    end
  end

  @doc false
  def __log__(level, message, metadata, command_base) do
    Effect.run({:workflow_log, level, message, metadata}, {:command, command_base})
  end

  @doc """
  Recover an activity's raw return value from a compensation handle.

  When an `activity/2` call uses `compensate:`, a success is returned as
  `{:ok, %Continuum.ActivityRef{}}` rather than a bare term. `unwrap/1` peels the
  ref back to the activity's raw return:

    * `unwrap(%Continuum.ActivityRef{raw_result: raw})` → `raw`
    * `unwrap({:ok, %Continuum.ActivityRef{} = ref})` → `ref.raw_result`
    * `unwrap(other)` → `other` (activities without `compensate:` are unchanged)
  """
  @doc since: "0.3.0"
  @spec unwrap(term()) :: term()
  def unwrap(%Continuum.ActivityRef{raw_result: raw}), do: raw
  def unwrap({:ok, %Continuum.ActivityRef{raw_result: raw}}), do: raw
  def unwrap(other), do: other

  @doc """
  Whether we are currently executing inside a workflow process. Useful
  in helper modules that branch on context.
  """
  @spec in_workflow?() :: boolean()
  def in_workflow? do
    Context.active?()
  end

  @doc """
  Journaled patch marker for in-place, backward-compatible workflow changes.

      def run(input) do
        if Continuum.patched?(:add_fraud_check_v2) do
          activity FraudCheck.v2(input)
        else
          activity FraudCheck.v1(input)
        end
      end

  Inside a workflow the first decision for `patched?(name)` is memoized for
  the run. A live decision journals a `patched` event with `value: true`;
  histories recorded *before* the patch line existed decide `false` without
  consuming an event. Every later call with the same name returns that first
  decision, including calls at another source line or after a suspension.

  Outside a workflow process (test setup, ordinary code) it returns `false`.

  Like `now/0` and `uuid4/0`, this is a macro so it captures `__CALLER__` for a
  stable command identity; modules that call it must `require Continuum`
  (`use Continuum.Workflow` does this for you).
  """
  @doc since: "0.3.0"
  defmacro patched?(patch_name) do
    command = command_base(__CALLER__, :patched)
    register_patch_site(__CALLER__, patch_name, command)

    quote do
      Continuum.__patched__(unquote(patch_name), unquote(Macro.escape(command)))
    end
  end

  @doc false
  def __patched__(patch_name, command_base) do
    if Context.active?() do
      Effect.run({:patched, patch_name}, {:command, command_base})
    else
      false
    end
  end

  # ---------------------------------------------------------------------------

  defp child(_module, false, _instance), do: nil
  defp child(module, true, instance), do: child(module, [], instance)

  defp child(module, opts, instance) do
    opts = opts |> List.wrap() |> Keyword.put(:instance, instance)
    Supervisor.child_spec({module, opts}, id: {module, instance.name})
  end

  defp activity_supervisor_child(opts, %{activity_executor: :builtin} = instance) do
    child(
      Continuum.Runtime.ActivityWorker.Supervisor,
      Keyword.get(opts, :activity_supervisor, []),
      instance
    )
  end

  defp activity_supervisor_child(_opts, _instance), do: nil

  defp partition_maintainer_child(opts, instance) do
    case Keyword.get(opts, :partition_maintainer, false) do
      false -> nil
      value -> child(Continuum.Runtime.PartitionMaintainer, value, instance)
    end
  end

  defp schedule_runner_child(_opts, %{repo: nil}), do: nil

  defp schedule_runner_child(opts, instance) do
    child(
      Continuum.Runtime.ScheduleRunner,
      Keyword.get(opts, :schedule_runner, []),
      instance
    )
  end

  defp configured_drain_timeout(opts) do
    case Keyword.get(opts, :heartbeater, []) do
      heartbeater_opts when is_list(heartbeater_opts) ->
        Keyword.get(heartbeater_opts, :drain_timeout_ms, 5_000)

      _other ->
        5_000
    end
  end

  @doc false
  def __generate_uuid4__ do
    <<u0::48, _::4, u1::12, _::2, u2::62>> = :crypto.strong_rand_bytes(16)

    <<a::32, b::16, c::16, d::16, e::48>> =
      <<u0::48, 4::4, u1::12, 2::2, u2::62>>

    :io_lib.format("~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b", [a, b, c, d, e])
    |> IO.iodata_to_binary()
  end

  defp command_base(env, kind) do
    {:side_effect, env.module, env.function, env.line, hash_term(kind)}
  end

  defp register_patch_site(%Macro.Env{module: nil}, _patch_name, _command), do: :ok

  defp register_patch_site(env, patch_name, command) do
    Module.put_attribute(env.module, :continuum_patch_sites, %{
      name: patch_name,
      command_id: command,
      file: env.file,
      line: env.line
    })
  rescue
    _ -> :ok
  end

  defp hash_term(term) do
    term
    |> :erlang.term_to_binary([:deterministic])
    |> then(&:crypto.hash(:sha256, &1))
    |> Base.encode16(case: :lower)
  end
end
