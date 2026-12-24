defmodule Continuum.Runtime.Engine do
  @moduledoc """
  GenServer-per-run. The heart of replay.

  Each run is owned by exactly one Engine GenServer process; the process is
  started by `start_run/3` under `Continuum.Runtime.RunSupervisor`.

  The same replay loop runs against both the in-memory journal and the
  Postgres journal. Postgres durability, scheduling, and fencing are provided
  by the journal adapter and runtime pollers around this engine.
  """

  use GenServer
  require Logger

  alias Continuum.{Runtime.Context, Runtime.Instance, Runtime.Lease, Telemetry}
  alias Continuum.Runtime.NamespacePrecondition
  import Continuum.Runtime.Journal, only: [is_durable_journal: 1]

  defstruct [
    :run_id,
    :start_id,
    :workflow_module,
    :input,
    :instance,
    :journal,
    :lease_owner,
    :lease_token,
    :cancel_requested_at,
    :trace_context,
    :resume?,
    :activity_stubs,
    :workflow,
    :version_hash,
    :status,
    :result,
    :error
  ]

  # ---------------------------------------------------------------------------
  # Public API
  # ---------------------------------------------------------------------------

  @doc """
  Start a fresh workflow run.
  """
  def start_run(workflow_module, input, opts \\ []) do
    run_id = Keyword.get(opts, :run_id, Continuum.Runtime.IdGen.run_id())
    # Only the dispatcher can resume a persisted row with its claimed input.
    start_child(workflow_module, input, run_id, Keyword.drop(opts, [:resume, :start_id]))
  end

  @doc false
  def resume_run(workflow_module, input, run_id, opts \\ []) do
    opts = Keyword.put(opts, :resume, true)
    start_child(workflow_module, input, run_id, opts)
  end

  defp start_child(workflow_module, input, run_id, opts) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    opts = Keyword.put(opts, :instance, instance)
    journal = Keyword.get(opts, :journal, Instance.journal(instance))
    run_id = registry_run_id(instance, journal, run_id, opts)

    with {:ok, reservation} <- reserve_claim(instance, opts) do
      opts = Keyword.put(opts, :claim_reservation, reservation)

      result =
        try do
          DynamicSupervisor.start_child(
            instance.run_supervisor,
            {__MODULE__, {workflow_module, input, run_id, opts}}
          )
        after
          cancel_claim(instance, reservation)
        end

      case result do
        {:ok, _pid} -> {:ok, run_id}
        {:error, _} = error -> error
      end
    end
  end

  # Signals and remote wakes use the spelling returned by the database.
  # Register the engine under that same ID even on the first start.
  defp registry_run_id(instance, journal, id, opts) when is_durable_journal(journal) do
    # Dispatcher and schedule claims already carry an exact stored ID.
    if opts[:resume] || opts[:schedule_claim],
      do: id,
      else: Continuum.Runtime.SQL.normalize_id(instance.repo, id)
  end

  defp registry_run_id(_instance, _journal, id, _opts), do: id

  @doc false
  def start_link({workflow_module, input, run_id, opts}) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

    GenServer.start_link(__MODULE__, {workflow_module, input, run_id, opts},
      name: via(instance, run_id)
    )
  end

  @doc false
  def child_spec({_workflow_module, _input, _run_id, _opts} = args) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [args]},
      restart: :temporary,
      type: :worker
    }
  end

  @doc """
  Cancel a running workflow.
  """
  def cancel(run_id, opts \\ []) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    journal = Keyword.get(opts, :journal, Instance.journal(instance))

    with {:ok, run_id} <- NamespacePrecondition.resolve(instance, journal, run_id, opts) do
      cancel_resolved(instance, run_id, opts)
    end
  end

  defp cancel_resolved(instance, run_id, opts) do
    case GenServer.whereis(via(instance, run_id)) do
      nil ->
        cancel_without_local_engine(instance, run_id, opts)

      pid ->
        try do
          GenServer.call(pid, cancel_message(opts))
        catch
          # The engine stopped between whereis and the call (run just went
          # terminal) or died mid-cancel. Fall through to the durable path —
          # mirroring cancel_remote/3 — instead of exiting the caller.
          :exit, _ -> cancel_without_local_engine(instance, run_id, opts)
        end
    end
  end

  defp cancel_message(opts) do
    if namespace = opts[:namespace], do: {:cancel, namespace}, else: :cancel
  end

  # The engine may be healthy on another node, holding a live lease the
  # durable path cannot steal. Forward to an engine that understands the
  # request before falling back to the durable lease-acquire path.
  defp cancel_without_local_engine(instance, run_id, opts) do
    case cancel_remote(instance, run_id, cancel_message(opts)) do
      {:ok, result} ->
        result

      :no_remote_engine ->
        case durable_cancel(instance, run_id, opts) do
          {:error, :owned_elsewhere} = error ->
            # Durable fallback: the owner holds a live lease but no engine is
            # reachable (partition, overload). Record the request with a plain
            # UPDATE — no lease needed — and the owning engine honors it on
            # its next lease heartbeat.
            case request_cancel(instance, run_id, opts[:namespace]) do
              :ok -> error
              {:error, reason} -> {:error, reason}
            end

          other ->
            other
        end
    end
  end

  defp request_cancel(instance, run_id, namespace) do
    {sql, params} = cancel_request_statement(instance.repo, run_id, namespace)

    case instance.repo.query(sql, params) do
      {:ok, %{num_rows: 1}} -> :ok
      {:ok, %{num_rows: 0}} -> classify_uncancelled_run(instance, run_id, namespace)
      {:error, reason} -> {:error, reason}
    end
  end

  defp cancel_request_statement(repo, run_id, namespace) do
    if Continuum.Runtime.SQL.sqlite?(repo) do
      now = Continuum.Runtime.SQL.timestamp(repo, Continuum.Runtime.SQL.utc_now())

      {"""
       UPDATE continuum_runs
       SET cancel_requested_at = ?2
       WHERE id = ?1
         AND (?3 IS NULL OR namespace = ?3)
         AND state IN ('running', 'suspended')
       """, [run_id, now, namespace]}
    else
      {"""
       UPDATE continuum_runs
       SET cancel_requested_at = clock_timestamp()
       WHERE id = $1::text::uuid
         AND ($2::text IS NULL OR namespace = $2)
         AND state IN ('running', 'suspended')
       """, [run_id, namespace]}
    end
  end

  defp classify_uncancelled_run(instance, run_id, namespace) do
    case Continuum.Runtime.Journal.Postgres.get_run_metadata(instance, run_id, namespace) do
      nil -> {:error, :not_found}
      %{state: state} when state in [:running, :suspended] -> {:error, :owned_elsewhere}
      %{state: state} -> {:error, {:run_not_active, state}}
    end
  end

  defp cancel_remote(instance, run_id, message) do
    # During rolling upgrades an older engine only accepts :cancel. Sending
    # the tuple would crash it, and dropping the namespace would weaken the
    # guard. Legacy owners pick up the scoped request on their heartbeat.
    group =
      case message do
        :cancel -> pg_group(instance, run_id)
        {:cancel, _} -> guarded_cancel_group(instance, run_id)
      end

    group
    |> pg_members()
    |> Enum.find_value(:no_remote_engine, fn pid ->
      try do
        {:ok, GenServer.call(pid, message, 5_000)}
      catch
        :exit, _ -> nil
      end
    end)
  end

  @doc """
  Block the caller until the run completes (or `timeout` ms elapses).

  Uses PubSub for prompt wakeups and periodically rechecks the journal
  in case a notice was missed. Works after the engine process has exited.

  Accepts `journal:` in opts to override which journal adapter to poll.
  """
  def await(run_id, timeout, opts \\ [])

  def await(run_id, timeout, opts)
      when timeout == :infinity or (is_integer(timeout) and timeout >= 0) do
    deadline = deadline(timeout)
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    journal = Keyword.get(opts, :journal, Instance.journal(instance))

    if is_durable_journal(journal) do
      with {:ok, namespace} <- NamespacePrecondition.from_options(opts),
           {:ok, target} <- journal.resolve_target(instance, run_id, namespace) do
        await_chain(instance, target.id, deadline, {journal, namespace, target.start_id})
      end
    else
      with {:ok, run_id} <- NamespacePrecondition.resolve(instance, journal, run_id, opts) do
        do_await(instance, run_id, deadline, {journal, opts[:namespace], nil})
      end
    end
  end

  def await(_run_id, timeout, _opts) do
    raise ArgumentError,
          "expected await timeout to be a non-negative integer or :infinity, got: #{inspect(timeout)}"
  end

  defp deadline(:infinity), do: :infinity
  defp deadline(timeout), do: System.monotonic_time(:millisecond) + timeout

  # A continuation can commit while waiting. The tuple is also a valid
  # workflow result, so only a recorded link can redirect the await.
  defp await_chain(instance, run_id, deadline, {journal, namespace, start_id} = source) do
    case do_await(instance, run_id, deadline, source) do
      {:ok, %{state: :completed, result: {:continued, _}}} = result ->
        case journal.resolve_target(instance, run_id, namespace, start_id) do
          {:ok, %{id: ^run_id}} ->
            result

          {:ok, target} ->
            await_chain(instance, target.id, deadline, {journal, namespace, target.start_id})

          {:error, _} = error ->
            error
        end

      result ->
        result
    end
  end

  # The journal behaviour guarantees get_run/2, but only the built-in
  # adapters guarantee a terminal PubSub message. In particular, :infinity
  # must not turn a custom adapter's lack of a notification into a deadlock.
  defp do_await(instance, run_id, deadline, {journal, _, _} = source)
       when not is_durable_journal(journal) and journal != Continuum.Runtime.Journal.InMemory do
    poll_until(instance, run_id, deadline, source)
  end

  defp do_await(instance, run_id, deadline, source) do
    case subscribe_run(instance, run_id) do
      :ok ->
        try do
          case poll_once(instance, run_id, source) do
            :pending -> await_run_finished(instance, run_id, deadline, source)
            result -> result
          end
        after
          unsubscribe_run(instance, run_id)
          # A broadcast can land between the poll and the unsubscribe; don't
          # leak {:run_finished, ...} messages into the caller's mailbox.
          flush_run_finished(run_id)
        end

      :error ->
        poll_until(instance, run_id, deadline, source)
    end
  end

  defp flush_run_finished(run_id) do
    receive do
      {:run_finished, ^run_id, _state, _payload} -> flush_run_finished(run_id)
    after
      0 -> :ok
    end
  end

  defp poll_until(instance, run_id, deadline, source) do
    case poll_once(instance, run_id, source) do
      :pending -> poll_pending(instance, run_id, deadline, source)
      result -> result
    end
  end

  defp poll_once(instance, run_id, {journal, namespace, start_id}) do
    run =
      if is_durable_journal(journal),
        do: journal.get_run(instance, run_id, namespace, start_id),
        else: NamespacePrecondition.get_run(instance, journal, run_id, namespace)

    case run do
      nil ->
        {:error, :not_found}

      %{state: :completed, result: result} ->
        {:ok, %{run_id: run_id, state: :completed, result: result}}

      %{state: :failed, error: err} when err in [:cancelled, :parent_cancelled] ->
        # Legacy rows (pre-"cancelled" state) and the in-memory adapter store
        # a cancel as failed + :cancelled; awaiters see one canonical state.
        {:error, %{run_id: run_id, state: :cancelled, error: :cancelled}}

      %{state: :failed, error: err} ->
        {:error, %{run_id: run_id, state: :failed, error: err}}

      %{state: :cancelled} ->
        {:error, %{run_id: run_id, state: :cancelled, error: :cancelled}}

      %{state: :stuck_unknown_version, error: err} ->
        {:error, %{run_id: run_id, state: :stuck_unknown_version, error: err}}

      %{state: :running} ->
        :pending

      %{state: :suspended} ->
        :pending
    end
  end

  @await_recheck_ms 250

  defp await_run_finished(instance, run_id, deadline, {_, namespace, start_id} = source) do
    timeout = min(remaining_timeout(deadline), @await_recheck_ms)

    receive do
      {:run_finished, ^run_id, state, payload} when is_nil(namespace) and is_nil(start_id) ->
        await_result(run_id, state, payload)

      # Broadcasts carry neither a namespace nor a start identity. They can
      # wake a durable waiter, but only the pinned row can supply its result.
      {:run_finished, ^run_id, _, _} ->
        recheck_await(instance, run_id, deadline, source)
    after
      timeout ->
        recheck_await(instance, run_id, deadline, source)
    end
  end

  defp recheck_await(instance, run_id, deadline, source) do
    case poll_once(instance, run_id, source) do
      :pending ->
        if deadline_expired?(deadline),
          do: {:error, :timeout},
          else: await_run_finished(instance, run_id, deadline, source)

      result ->
        result
    end
  end

  defp poll_pending(instance, run_id, deadline, source) do
    if deadline_expired?(deadline) do
      {:error, :timeout}
    else
      Process.sleep(5)
      poll_until(instance, run_id, deadline, source)
    end
  end

  defp remaining_timeout(:infinity), do: :infinity
  defp remaining_timeout(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  defp deadline_expired?(:infinity), do: false
  defp deadline_expired?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  defp await_result(run_id, :completed, result) do
    {:ok, %{run_id: run_id, state: :completed, result: result}}
  end

  defp await_result(run_id, :failed, error) do
    {:error, %{run_id: run_id, state: :failed, error: error}}
  end

  defp await_result(run_id, :cancelled, payload) do
    {:error, %{run_id: run_id, state: :cancelled, error: payload}}
  end

  defp run_topic(run_id), do: "continuum:run:#{run_id}"

  defp subscribe_run(instance, run_id) do
    if Process.whereis(instance.pubsub) do
      Phoenix.PubSub.subscribe(instance.pubsub, run_topic(run_id))
    else
      :error
    end
  end

  defp unsubscribe_run(instance, run_id) do
    if Process.whereis(instance.pubsub) do
      Phoenix.PubSub.unsubscribe(instance.pubsub, run_topic(run_id))
    end
  end

  def broadcast_run_finished(instance, run_id, state, payload) do
    if Process.whereis(instance.pubsub) do
      Phoenix.PubSub.broadcast(
        instance.pubsub,
        run_topic(run_id),
        {:run_finished, run_id, state, payload}
      )
    end

    Continuum.Observer.broadcast_run_state_changed(instance, run_id, state)

    :ok
  end

  @doc false
  def wake(run_id), do: wake(Instance.default(), run_id)

  def wake(instance, run_id) do
    case GenServer.whereis(via(instance, run_id)) do
      nil -> wake_remote(instance, run_id)
      pid -> GenServer.cast(pid, :wake)
    end
  end

  defp via(instance, run_id), do: {:via, Registry, {instance.registry, run_id}}

  defp wake_remote(instance, run_id) do
    case pg_members(pg_group(instance, run_id)) do
      [] ->
        {:error, :not_found}

      members ->
        # Cast to every member, not just the head — membership can briefly
        # contain a stale pid of a dead engine, and a wake to a dead pid is a
        # harmless no-op while a missed wake strands the run.
        Enum.each(members, fn pid ->
          Telemetry.execute([:continuum, :run, :forwarded], %{}, %{
            instance: instance.name,
            run_id: run_id,
            from_node: node(),
            to_node: node(pid)
          })

          GenServer.cast(pid, :wake)
        end)

        :ok
    end
  end

  defp pg_members(group) do
    :pg.get_members(:continuum, group)
  rescue
    _ -> []
  catch
    :exit, _ -> []
  end

  defp pg_group(instance, run_id), do: {instance.name, run_id}
  defp guarded_cancel_group(instance, run_id), do: {instance.name, run_id, :guarded_cancel}

  # ---------------------------------------------------------------------------
  # GenServer callbacks
  # ---------------------------------------------------------------------------

  @impl true
  def init({workflow_module, input, run_id, opts}) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
    journal = Keyword.get(opts, :journal, Instance.journal(instance))
    # Load the adapter before any function_exported?/3 capability checks below
    # (start_run/5, get_run/2). A not-yet-loaded module fails those checks
    # silently, which would drop namespace/attributes on start or the resumed
    # trace context on resume (the resume path skips start_run, so guarding only
    # there is not enough).
    Code.ensure_loaded(journal)
    trace_context = initial_trace_context(opts)

    opts =
      Keyword.put(
        opts,
        :activities,
        Continuum.Runtime.ActivityStubs.validate!(Keyword.get(opts, :activities, %{}), journal)
      )

    start_result =
      if Keyword.get(opts, :resume, false) do
        {:ok, nil}
      else
        case start_run(journal, instance, run_id, workflow_module, input, trace_context, opts) do
          :ok -> {:ok, nil}
          {:ok, %Lease{} = lease} -> {:ok, lease}
          {:error, reason} -> {:error, reason}
        end
      end

    case start_result do
      {:ok, start_lease} ->
        init_started_run(
          workflow_module,
          input,
          run_id,
          opts,
          instance,
          journal,
          trace_context,
          start_lease
        )

      {:error, reason} ->
        {:stop, reason}
    end
  end

  defp init_started_run(
         workflow_module,
         input,
         run_id,
         opts,
         instance,
         journal,
         trace_context,
         start_lease
       ) do
    {lease_owner, lease_token, cancel_requested_at} =
      acquire_lease(instance, journal, run_id, opts, start_lease)

    if is_nil(lease_token) do
      track_engine(instance, run_id, Keyword.get(opts, :claim_reservation))
    end

    trace_context = resume_trace_context(journal, instance, run_id, trace_context, opts)
    join_pg(instance, run_id)

    state = %__MODULE__{
      run_id: run_id,
      start_id: if(start_lease, do: start_lease.start_id, else: opts[:start_id]),
      workflow_module: workflow_module,
      input: input,
      instance: instance,
      journal: journal,
      lease_owner: lease_owner,
      lease_token: lease_token,
      cancel_requested_at: cancel_requested_at,
      trace_context: trace_context,
      resume?: Keyword.get(opts, :resume, false),
      activity_stubs: Keyword.get(opts, :activities, %{}),
      workflow: Keyword.get(opts, :workflow),
      version_hash: Keyword.get(opts, :version_hash),
      status: :running,
      result: nil,
      error: nil
    }

    Telemetry.execute(
      [:continuum, :run, :started],
      %{},
      run_metadata(state, %{
        resumed?: Keyword.get(opts, :resume, false),
        lease_owner: lease_owner
      })
    )

    Continuum.Observer.broadcast_run_state_changed(instance, run_id, :running)

    {:ok, state, {:continue, :run}}
  end

  @impl true
  def handle_continue(:run, %{cancel_requested_at: cancel_requested_at} = state)
      when not is_nil(cancel_requested_at) do
    honor_cancel_request(state)
  end

  def handle_continue(:run, state) do
    state |> attempt_run() |> finalize()
  end

  @impl true
  def handle_cast(:wake, state) do
    clear_durable_wake(state)
    {:noreply, state, {:continue, :run}}
  end

  def handle_cast(:drain, %{journal: journal, lease_token: token} = state)
      when is_durable_journal(journal) and is_integer(token) do
    case Lease.release(state.run_id, state.lease_owner, token, repo: state.instance.repo) do
      result when result in [:ok, {:error, :lost}] ->
        state = %{state | status: :drained}
        Telemetry.execute([:continuum, :run, :drained], %{}, run_metadata(state))
        {:stop, :normal, state}

      {:error, reason} ->
        Logger.error("Workflow #{state.run_id} drain release failed: #{inspect(reason)}")
        {:noreply, state}
    end
  end

  def handle_cast(:drain, state), do: {:stop, :normal, %{state | status: :drained}}

  # A cancelled engine can outlive its row. Resolve the incoming token to
  # its actual start before handing it to a process retaining workflow input.
  # A delayed offer that has itself lost the lease must not retire a new owner.
  def handle_call(
        {:adopt_lease, run_id, owner, token, cancel_requested_at},
        _from,
        %{run_id: run_id, journal: journal} = state
      )
      when is_durable_journal(journal) do
    case Lease.current_start(state.instance.repo, run_id, owner, token) do
      nil ->
        {:reply, {:error, :stale_lease}, state}

      start_id when start_id == state.start_id ->
        track_lease(state.instance, %Lease{run_id: run_id, owner: owner, token: token}, nil)

        state = %{
          state
          | lease_owner: owner,
            lease_token: token,
            cancel_requested_at: cancel_requested_at
        }

        {:reply, :ok, state, {:continue, :run}}

      _other_start ->
        untrack_lease(state)
        # The dispatcher may retry immediately upon receiving the reply.
        Registry.unregister(state.instance.registry, run_id)
        {:stop, :normal, {:error, :run_mismatch}, state}
    end
  end

  def handle_call({:adopt_lease, _run_id, _owner, _token, _cancel_requested_at}, _from, state) do
    {:reply, {:error, :run_mismatch}, state}
  end

  @impl true
  def handle_call(:cancel, from, state), do: handle_call({:cancel, nil}, from, state)

  def handle_call({:cancel, namespace}, _from, state) do
    # The journal adapter is the single broadcaster of the terminal
    # {:run_finished, _, :cancelled, _} message — a second broadcast here
    # would leak a duplicate into awaiting callers' mailboxes.
    case cancel_run(state, namespace) do
      {:error, :not_found} = error ->
        # A stale caller may have reached a new engine with the same ID.
        # Leave its lease and process intact.
        {:reply, error, state}

      :ok ->
        state = %{state | status: :cancelled, error: :cancelled}
        Telemetry.execute([:continuum, :run, :cancelled], %{}, run_metadata(state))

        untrack_lease(state)
        {:stop, :normal, :ok, state}
    end
  rescue
    error in Continuum.Runtime.JournalError ->
      # Lease rotated under this engine or the run already went terminal —
      # reply with the structured reason (mirroring the heartbeat-driven
      # cancel handler) instead of crashing and exiting the caller.
      untrack_lease(state)
      {:stop, :normal, {:error, error.reason}, state}
  end

  @doc false
  def adopt_lease(pid, run_id, owner, token, opts \\ []) do
    cancel_requested_at = Keyword.get(opts, :cancel_requested_at)
    timeout = Keyword.get(opts, :timeout, 1_000)

    GenServer.call(pid, {:adopt_lease, run_id, owner, token, cancel_requested_at}, timeout)
  catch
    :exit, {:noproc, _} -> {:error, :noproc}
    :exit, {:timeout, _} -> {:error, :timeout}
    :exit, reason -> {:error, reason}
  end

  @doc false
  def drain(pid) when is_pid(pid), do: GenServer.cast(pid, :drain)

  @impl true
  def handle_info(
        :continuum_signal_timeout,
        %{journal: Continuum.Runtime.Journal.InMemory} = state
      ) do
    {:noreply, state, {:continue, :run}}
  end

  def handle_info(
        {:continuum_lease_lost, run_id, token},
        %{run_id: run_id, lease_token: token} = state
      ) do
    Logger.warning("Workflow #{run_id} lost its Postgres lease; stopping stale engine")
    {:stop, :normal, state}
  end

  def handle_info({:continuum_lease_lost, _run_id, _token}, state), do: {:noreply, state}

  # A durable cancel request recorded while this engine was unreachable
  # (see cancel_without_local_engine/3), surfaced by the lease heartbeat.
  def handle_info({:continuum_cancel_requested, run_id}, %{run_id: run_id} = state) do
    honor_cancel_request(state)
  end

  def handle_info({:continuum_cancel_requested, _run_id}, state), do: {:noreply, state}

  defp honor_cancel_request(state) do
    :ok = cancel_run(state)
    state = %{state | status: :cancelled, error: :cancelled}
    Telemetry.execute([:continuum, :run, :cancelled], %{}, run_metadata(state))
    untrack_lease(state)
    {:stop, :normal, state}
  rescue
    error in Continuum.Runtime.JournalError ->
      # Run already terminal or lease rotated between the heartbeat and this
      # message — nothing left to cancel.
      Logger.debug(
        "Workflow #{state.run_id} cancel request not applicable: " <>
          Exception.message(error)
      )

      untrack_lease(state)
      {:stop, :normal, state}
  end

  defp clear_durable_wake(%{journal: journal} = state) when is_durable_journal(journal) do
    journal.clear_next_wakeup!(state.instance, state.run_id, state.lease_token)
  end

  defp clear_durable_wake(_state), do: :ok

  @impl true
  def terminate(_reason, state) do
    leave_pg(state.instance, state.run_id)
    :ok
  end

  # ---------------------------------------------------------------------------
  # Replay loop
  # ---------------------------------------------------------------------------

  defp attempt_run(state) do
    case resolve_workflow_entrypoint(state) do
      {:ok, state} -> attempt_resolved_run(state)
      {:error, error, state} -> unknown_version(state, error)
    end
  end

  defp attempt_resolved_run(state) do
    {snapshot, history} = load_replay_history(state)

    ctx = %Context{
      run_id: state.run_id,
      history: history,
      history_offset: history_offset(snapshot),
      snapshot_steps: snapshot_steps(snapshot),
      cursor: 0,
      workflow_module: state.workflow_module,
      lease_token: state.lease_token,
      trace_context: state.trace_context,
      instance: state.instance,
      journal: state.journal,
      activity_stubs: state.activity_stubs || %{}
    }

    Context.put(ctx)

    # Only the workflow body runs inside the try: a journal exception during
    # complete_run/suspend_run must crash the engine (crash-and-resume replays
    # and finishes the run) instead of being caught here and turning a run
    # whose logic succeeded into a permanent failure.
    outcome =
      try do
        result = state.workflow_module.run(state.input)
        Context.validate_return!(result)
        {:completed, result}
      catch
        :throw, {:continuum_suspend, reason} ->
          {:suspended, reason}

        :throw, {:continuum_continued_as_new, next_run_id} ->
          {:continued, next_run_id}

        kind, reason ->
          stacktrace = __STACKTRACE__

          cond do
            lease_lost?(kind, reason) ->
              :lease_lost

            journal_exception?(kind, reason) ->
              # A journal-layer failure mid-effect is not a workflow failure:
              # the write rolled back, so rethrow past this catch-all and let
              # crash-and-resume retry, rather than failing the run with a DB
              # exception as its "error".
              :erlang.raise(kind, reason, stacktrace)

            true ->
              {failure, stacktrace} = Continuum.RunFailure.split({kind, reason, stacktrace})
              {:failed, {kind, failure.reason, stacktrace}, failure}
          end
      after
        Context.clear()
      end

    case outcome do
      {:completed, result} -> complete_run(state, result)
      {:suspended, reason} -> suspend_run(state, reason)
      {:continued, next_run_id} -> continued_run(state, next_run_id)
      :lease_lost -> lease_lost(state)
      {:failed, journal_error, state_error} -> fail_run(state, journal_error, state_error)
    end
  end

  # Only raw database exceptions are transient: a JournalError is a
  # deterministic, already-rolled-back rejection (lease cases are handled by
  # lease_lost?/2 before this) and should fail the run like any other error.
  defp journal_exception?(:error, %DBConnection.ConnectionError{}), do: true
  defp journal_exception?(:error, %Postgrex.Error{}), do: true
  defp journal_exception?(:error, error) when is_struct(error, Exqlite.Error), do: true
  defp journal_exception?(_kind, _reason), do: false

  defp resolve_workflow_entrypoint(%{resume?: false, journal: journal} = state)
       when is_durable_journal(journal) do
    case Continuum.VersionRegistry.ensure_registered(state.workflow_module, state.instance) do
      {:ok, %{entrypoint: entrypoint, workflow_string: workflow, version_hash: version_hash}} ->
        {:ok,
         %{
           state
           | workflow_module: entrypoint,
             workflow: workflow,
             version_hash: version_hash
         }}

      {:error, reason} ->
        {:error, reason, state}
    end
  end

  defp resolve_workflow_entrypoint(%{journal: journal} = state)
       when is_durable_journal(journal) do
    {workflow, version_hash} =
      if state.workflow && state.version_hash do
        {state.workflow, state.version_hash}
      else
        run = state.journal.get_run(state.instance, state.run_id) || %{}

        {state.workflow || Map.get(run, :workflow),
         state.version_hash || Map.get(run, :version_hash)}
      end

    case Continuum.VersionRegistry.resolve(workflow, version_hash, state.instance) do
      {:ok, %{entrypoint: entrypoint}} ->
        {:ok,
         %{state | workflow_module: entrypoint, workflow: workflow, version_hash: version_hash}}

      {:error, _reason} ->
        error = %Continuum.UnknownVersionError{
          run_id: state.run_id,
          workflow: workflow,
          version_hash: version_hash
        }

        {:error, error, %{state | workflow: workflow, version_hash: version_hash}}
    end
  end

  # In-memory runs are intentionally dispatched with the exact module supplied
  # by the caller/test helper; durable version resolution is Postgres-only.
  defp resolve_workflow_entrypoint(state), do: {:ok, state}

  defp load_replay_history(state) do
    {snapshot, events} =
      state.journal.load_with_snapshot(state.instance, state.run_id, state.lease_token)

    if compatible_snapshot?(snapshot, state.workflow_module) do
      {snapshot, events}
    else
      {nil, state.journal.load(state.instance, state.run_id)}
    end
  end

  defp compatible_snapshot?(nil, _workflow_module), do: true

  defp compatible_snapshot?(%Continuum.Snapshot{version_hash: version_hash}, workflow_module) do
    version_hash == workflow_version_hash(workflow_module)
  end

  defp workflow_version_hash(workflow_module) do
    workflow_module.__continuum_workflow__().version_hash
  rescue
    UndefinedFunctionError -> <<0::256>>
  end

  defp history_offset(nil), do: 0
  defp history_offset(%Continuum.Snapshot{through_seq: through_seq}), do: through_seq + 1

  defp snapshot_steps(nil), do: %{}
  defp snapshot_steps(%Continuum.Snapshot{steps_by_seq: steps}), do: steps || %{}

  defp complete_run(state, result) do
    # The journal owns completion and failure notifications, including when
    # terminal writes come from outside the engine.
    :ok = state.journal.complete!(state.instance, state.run_id, result, state.lease_token)

    Telemetry.execute([:continuum, :run, :completed], %{}, run_metadata(state))

    %{state | status: :completed, result: result}
  rescue
    error ->
      if lease_lost?(:error, error), do: lease_lost(state), else: reraise(error, __STACKTRACE__)
  end

  defp continued_run(state, next_run_id) do
    # The run row was already marked completed (with result {:continued, _}) in
    # the continue_as_new transaction; the engine just acknowledges and stops.
    # The Dispatcher claims the fresh run on its next poll.
    :ok =
      broadcast_run_finished(state.instance, state.run_id, :completed, {:continued, next_run_id})

    %{state | status: :completed, result: {:continued, next_run_id}}
  end

  defp suspend_run(state, reason) do
    Logger.debug("Workflow #{state.run_id} suspended: #{inspect(reason)}")
    :ok = state.journal.suspend!(state.instance, state.run_id, state.lease_token)

    Telemetry.execute([:continuum, :run, :suspended], %{}, run_metadata(state, %{reason: reason}))
    Continuum.Observer.broadcast_run_state_changed(state.instance, state.run_id, :suspended)

    %{state | status: :suspended}
  rescue
    error ->
      if lease_lost?(:error, error), do: lease_lost(state), else: reraise(error, __STACKTRACE__)
  end

  defp fail_run(state, journal_error, state_error) do
    :ok = state.journal.fail!(state.instance, state.run_id, journal_error, state.lease_token)

    Telemetry.execute(
      [:continuum, :run, :failed],
      %{},
      run_metadata(state, %{error: state_error})
    )

    %{state | status: :failed, error: state_error}
  rescue
    error ->
      if lease_lost?(:error, error), do: lease_lost(state), else: reraise(error, __STACKTRACE__)
  end

  # An unknown version is a fact about *this node*, not the run: release the
  # lease and leave the run suspended so a node that has the version loaded
  # can claim it. Marking it stuck globally would let one stale node poison a
  # run forever (rolling deploys).
  defp unknown_version(%{journal: journal} = state, error) when is_durable_journal(journal) do
    :ok =
      journal.release_unknown_version!(
        state.instance,
        state.run_id,
        state.lease_token
      )

    Telemetry.execute(
      [:continuum, :run, :unknown_version],
      %{},
      run_metadata(state, %{
        workflow: state.workflow,
        version_hash: state.version_hash,
        error: error
      })
    )

    Continuum.Observer.broadcast_run_state_changed(state.instance, state.run_id, :suspended)

    %{state | status: :unknown_version_released, error: error}
  rescue
    mark_error ->
      if lease_lost?(:error, mark_error),
        do: lease_lost(state),
        else: fail_run(state, {:error, error, []}, {:error, error})
  end

  defp cancel_run(state, namespace \\ nil)

  defp cancel_run(%{journal: journal} = state, namespace)
       when is_durable_journal(journal) or journal == Continuum.Runtime.Journal.InMemory do
    journal.cancel_run!(state.instance, state.run_id, state.lease_token, namespace)
  end

  defp cancel_run(state, namespace) do
    if is_nil(namespace) or
         NamespacePrecondition.get_run(state.instance, state.journal, state.run_id, namespace) !=
           nil do
      state.journal.fail!(state.instance, state.run_id, :cancelled, state.lease_token)
    else
      {:error, :not_found}
    end
  end

  defp durable_cancel(%Instance{repo: nil}, _run_id, _opts), do: {:error, :not_found}

  defp durable_cancel(instance, run_id, opts) do
    journal = Keyword.get(opts, :journal, Instance.journal(instance))

    case journal do
      journal when is_durable_journal(journal) ->
        case Lease.acquire(run_id,
               owner: Keyword.get_lazy(opts, :lease_owner, fn -> Lease.owner(instance.name) end),
               repo: instance.repo,
               namespace: opts[:namespace],
               ttl_seconds: Keyword.get(opts, :lease_ttl_seconds, 30)
             ) do
          {:ok, lease} ->
            journal.cancel_run!(instance, run_id, lease.token, opts[:namespace])

          {:error, :not_acquired} ->
            classify_uncancelled_run(instance, run_id, opts[:namespace])

          {:error, reason} ->
            {:error, reason}
        end

      _other ->
        {:error, :not_found}
    end
  rescue
    error -> {:error, error}
  end

  defp finalize(%{status: :suspended} = state), do: {:noreply, state}

  defp finalize(%{status: :lease_lost} = state) do
    untrack_lease(state)
    {:stop, :normal, state}
  end

  defp finalize(state) do
    untrack_lease(state)
    {:stop, :normal, state}
  end

  # Fresh Postgres starts are leased at insert time (same transaction) — the
  # lease comes back from start_run and there is no acquire window for a
  # concurrent dispatcher to steal.
  defp acquire_lease(instance, _journal, _run_id, opts, %Lease{} = lease) do
    track_lease(instance, lease, Keyword.get(opts, :claim_reservation))
    {lease.owner, lease.token, lease.cancel_requested_at}
  end

  defp acquire_lease(instance, journal, run_id, opts, nil) when is_durable_journal(journal) do
    case {Keyword.get(opts, :lease_owner), Keyword.get(opts, :lease_token)} do
      {owner, token} when is_binary(owner) and is_integer(token) ->
        cancel_requested_at = Keyword.get(opts, :cancel_requested_at)

        track_lease(
          instance,
          %Lease{run_id: run_id, owner: owner, token: token},
          Keyword.get(opts, :claim_reservation)
        )

        {owner, token, cancel_requested_at}

      _ ->
        lease =
          Lease.acquire!(run_id,
            owner: Keyword.get_lazy(opts, :lease_owner, fn -> Lease.owner(instance.name) end),
            repo: instance.repo,
            ttl_seconds: Keyword.get(opts, :lease_ttl_seconds, 30)
          )

        track_lease(instance, lease, Keyword.get(opts, :claim_reservation))
        {lease.owner, lease.token, lease.cancel_requested_at}
    end
  end

  defp acquire_lease(_instance, _journal, _run_id, _opts, nil), do: {nil, nil, nil}

  defp track_lease(instance, %Lease{} = lease, reservation) do
    if Process.whereis(instance.heartbeater) do
      case Continuum.Runtime.Lease.Heartbeater.track(instance, lease, self(), reservation) do
        :ok ->
          :ok

        {:error, reason} ->
          Lease.release(lease.run_id, lease.owner, lease.token, repo: instance.repo)
          raise "Continuum runtime is not ready to claim work: #{inspect(reason)}"
      end
    end
  end

  defp reserve_claim(instance, _opts) do
    if Process.whereis(instance.heartbeater) do
      Continuum.Runtime.Lease.Heartbeater.reserve_claim(instance)
    else
      {:ok, nil}
    end
  end

  defp track_engine(instance, run_id, reservation) do
    if Process.whereis(instance.heartbeater) do
      case Continuum.Runtime.Lease.Heartbeater.track_engine(
             instance,
             run_id,
             self(),
             reservation
           ) do
        :ok -> :ok
        {:error, reason} -> raise "Continuum runtime is not ready: #{inspect(reason)}"
      end
    end
  end

  defp cancel_claim(_instance, nil), do: :ok

  defp cancel_claim(instance, reservation) do
    if Process.whereis(instance.heartbeater) do
      Continuum.Runtime.Lease.Heartbeater.cancel_claim(instance, reservation)
    else
      :ok
    end
  catch
    :exit, _ -> :ok
  end

  defp join_pg(instance, run_id) do
    :pg.join(:continuum, pg_group(instance, run_id), self())
    :pg.join(:continuum, guarded_cancel_group(instance, run_id), self())
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  defp leave_pg(instance, run_id) do
    :pg.leave(:continuum, guarded_cancel_group(instance, run_id), self())
    :pg.leave(:continuum, pg_group(instance, run_id), self())
  rescue
    _ -> :ok
  catch
    :exit, _ -> :ok
  end

  defp untrack_lease(%{instance: instance, run_id: run_id, lease_token: token})
       when is_integer(token) do
    if Process.whereis(instance.heartbeater) do
      Continuum.Runtime.Lease.Heartbeater.untrack(instance, run_id)
    end
  end

  defp untrack_lease(_state), do: :ok

  defp lease_lost(state) do
    Logger.warning("Workflow #{state.run_id} lost its Postgres lease; stopping stale engine")

    Telemetry.execute([:continuum, :run, :lease_lost], %{}, run_metadata(state))
    Continuum.Observer.broadcast_run_state_changed(state.instance, state.run_id, :lease_lost)

    %{state | status: :lease_lost}
  end

  defp start_run(journal, instance, run_id, workflow_module, input, trace_context, opts) do
    if function_exported?(journal, :start_run, 5) do
      journal.start_run(instance, run_id, workflow_module, input,
        trace_context: trace_context,
        namespace: Keyword.get(opts, :namespace, "default"),
        attributes: Keyword.get(opts, :attributes, %{}),
        idempotency_key: Keyword.get(opts, :idempotency_key),
        lease: start_lease_opts(journal, instance, opts)
      )
    else
      journal.start_run(instance, run_id, workflow_module, input)
    end
  end

  defp start_lease_opts(journal, instance, opts) when is_durable_journal(journal) do
    [
      registered_run_id?: true,
      schedule_claim: Keyword.get(opts, :schedule_claim),
      owner: Keyword.get_lazy(opts, :lease_owner, fn -> Lease.owner(instance.name) end),
      ttl_seconds: Keyword.get(opts, :lease_ttl_seconds, 30)
    ]
  end

  defp start_lease_opts(_journal, _instance, _opts), do: nil

  defp initial_trace_context(opts) do
    case Keyword.fetch(opts, :trace_context) do
      {:ok, trace_context} -> normalize_trace_context(trace_context)
      :error -> current_trace_context()
    end
  end

  defp resume_trace_context(journal, instance, run_id, trace_context, opts) do
    if Keyword.get(opts, :resume, false) and is_nil(trace_context) and
         function_exported?(journal, :get_run, 2) do
      case journal.get_run(instance, run_id) do
        %{trace_context: loaded_trace_context} -> loaded_trace_context
        _ -> nil
      end
    else
      trace_context
    end
  end

  defp normalize_trace_context(nil), do: nil
  defp normalize_trace_context(trace_context) when is_binary(trace_context), do: trace_context

  defp normalize_trace_context(other) do
    raise ArgumentError, "expected :trace_context to be a binary or nil, got: #{inspect(other)}"
  end

  defp current_trace_context do
    Process.get(:continuum_trace_context) || otel_traceparent()
  end

  defp otel_traceparent do
    if Code.ensure_loaded?(:otel_propagator_text_map) and
         function_exported?(:otel_propagator_text_map, :inject, 1) do
      :otel_propagator_text_map
      |> apply(:inject, [%{}])
      |> extract_traceparent()
    end
  rescue
    _ -> nil
  end

  defp extract_traceparent(%{} = carrier) do
    case carrier do
      %{"traceparent" => value} -> value
      %{traceparent: value} -> value
      _other -> nil
    end
  end

  defp extract_traceparent(carrier) when is_list(carrier) do
    Enum.find_value(carrier, fn
      {"traceparent", value} -> value
      {:traceparent, value} -> value
      _ -> nil
    end)
  end

  defp extract_traceparent(_carrier), do: nil

  defp run_metadata(state, extra \\ %{}) do
    %{
      instance: state.instance.name,
      run_id: state.run_id,
      workflow: state.workflow_module,
      lease_token: state.lease_token,
      trace_context: state.trace_context
    }
    |> Map.merge(extra)
  end

  defp lease_lost?(:error, %Continuum.Runtime.JournalError{} = error) do
    Continuum.Runtime.JournalError.lease_lost?(error)
  end

  defp lease_lost?(:error, %RuntimeError{message: message}) do
    String.contains?(message, "lease token mismatch") or
      String.contains?(message, "lease_mismatch")
  end

  defp lease_lost?(_kind, _reason), do: false
end
