defmodule Continuum.Runtime.Journal.Postgres do
  @moduledoc """
  Durable journal adapter backed by Postgres via Ecto.

  Implements the `Continuum.Runtime.Journal` behaviour. Every append
  operation is transactional and CAS-guarded by the lease state on the
  run row. Appends lock the run row, validate the lease token, assign a
  sequence number, and insert the event in one transaction.

  This module is also the implementation behind
  `Continuum.Runtime.Journal.SQLite`: statements that differ between the two
  dialects are selected by the repo's adapter.

  The replay loop and engine code are identical whether this adapter or
  `InMemory` is in use — the only difference is durability and the
  fencing-token enforcement on writes.
  """

  @behaviour Continuum.Runtime.Journal

  import Ecto.Query

  require Logger

  alias Continuum.Runtime.{
    Instance,
    Journal.RetryHistory,
    JournalError,
    SignalWait,
    Snapshotter,
    SQL
  }

  alias Continuum.Schema.{
    ActivityAttempt,
    ActivityResult,
    ActivityTask,
    Event,
    Run,
    RunIngressKey,
    Signal,
    Snapshot,
    Timer
  }

  alias Continuum.{DurableTerm, Telemetry}

  @sqlite_ingress_key_constraint :continuum_runs_namespace_workflow_idempotency_key_index

  @impl true
  def start_run(%Instance{} = instance, run_id, workflow, input, opts \\ []) do
    with_repo(instance, fn -> start_run_with_repo(run_id, workflow, input, opts) end)
  end

  defp start_run_with_repo(run_id, workflow, input, opts) do
    # The engine is already registered under the resolved ID. A second
    # lookup could change the spelling if a legacy SQLite row was pruned.
    run_id =
      if opts[:lease][:registered_run_id?], do: run_id, else: SQL.normalize_id(repo(), run_id)

    {changeset, workflow, namespace, idempotency_key} = prepare_run(run_id, workflow, input, opts)

    case Keyword.get(opts, :lease) do
      nil ->
        insert_run(
          changeset,
          run_id,
          workflow,
          namespace,
          idempotency_key
        )

      lease_opts ->
        insert_run_with_lease(
          changeset,
          run_id,
          lease_opts,
          workflow,
          namespace,
          idempotency_key
        )
    end
  end

  defp prepare_run(run_id, workflow, input, opts) do
    metadata = workflow_metadata(workflow)
    namespace = normalize_namespace(Keyword.get(opts, :namespace, "default"))
    idempotency_key = normalize_ingress_key(Keyword.get(opts, :idempotency_key))

    changeset =
      %Run{}
      |> Ecto.Changeset.change(%{
        id: run_id,
        workflow: metadata.workflow,
        version_hash: metadata.version_hash,
        namespace: namespace,
        idempotency_key: idempotency_key,
        state: "running",
        input: encode_term(input, :input),
        attributes: normalize_attributes(Keyword.get(opts, :attributes, %{})),
        correlation_id: run_id,
        trace_context: Keyword.get(opts, :trace_context)
      })
      |> stamp_sqlite_defaults([:started_at])
      |> Ecto.Changeset.unique_constraint(:idempotency_key,
        name: :continuum_runs_ingress_key_idx
      )
      # SQLite reports unique violations by column list.
      |> Ecto.Changeset.unique_constraint(:idempotency_key,
        name: @sqlite_ingress_key_constraint
      )

    {changeset, metadata.workflow, namespace, idempotency_key}
  end

  @doc false
  def enqueue_run(%Instance{} = instance, run_id, workflow, input, opts) do
    with_repo(instance, fn ->
      unless repo().in_transaction?(), do: raise(ArgumentError, "enqueue requires a transaction")
      run_id = SQL.normalize_id(repo(), run_id)
      {changeset, workflow, namespace, key} = prepare_run(run_id, workflow, input, opts)

      case reserve_ingress_key(namespace, workflow, key, run_id) do
        :ok ->
          case insert_incarnation(changeset) do
            {:ok, _run} -> {:ok, %{run_id: run_id, status: :enqueued}}
            {:error, reason} -> {:error, reason}
          end

        {:existing, existing_id} ->
          {:ok, %{run_id: existing_id, status: :existing}}

        {:error, _} = error ->
          error
      end
    end)
  end

  # Inserting first serializes with deletion of an old row with this ID.
  # A fresh statement sees the references left by pruning or archival. Only
  # the exact ingress reservation just made by this transaction is ours.
  defp insert_incarnation(changeset) do
    changeset =
      changeset
      |> Ecto.Changeset.unique_constraint(:id, name: :continuum_runs_pkey)
      |> Ecto.Changeset.unique_constraint(:id, name: :continuum_runs_id_index)

    with {:ok, run} <- repo().insert(changeset) do
      references =
        from(r in Run,
          where: r.id != ^run.id,
          where:
            r.correlation_id == ^run.id or r.continued_from_run_id == ^run.id or
              r.parent_run_id == ^run.id
        )

      keys = conflicting_ingress_keys([run.id])
      results = from(a in ActivityResult, where: a.run_id == ^run.id)

      reserved =
        from(r in Run,
          where: r.id == ^run.id,
          where:
            exists(subquery(references)) or exists(subquery(keys)) or exists(subquery(results))
        )

      if repo().exists?(reserved), do: {:error, :already_exists}, else: {:ok, run}
    end
  end

  # A derived ID can also be occupied by an unrelated explicit start. Only
  # the run's primary key collision allows trying another derived candidate.
  defp insert_descendant(changeset) do
    case insert_incarnation(changeset) do
      {:error, %Ecto.Changeset{errors: [id: {_, metadata}]}} = error ->
        if metadata[:constraint] == :unique, do: {:error, :already_exists}, else: error

      other ->
        other
    end
  end

  @doc false
  def conflicting_ingress_keys(run_ids) do
    from(k in RunIngressKey,
      join: r in Run,
      on: r.id == k.run_id,
      where: k.run_id in ^run_ids,
      where:
        is_nil(r.idempotency_key) or k.idempotency_key != r.idempotency_key or
          k.namespace != r.namespace or k.workflow != r.workflow,
      select: k.run_id
    )
  end

  defp insert_run(changeset, run_id, workflow, namespace, idempotency_key) do
    result =
      transaction(fn ->
        reserve_ingress_key!(namespace, workflow, idempotency_key, run_id)

        case insert_incarnation(changeset) do
          {:ok, _run} -> :ok
          {:error, reason} -> repo().rollback(reason)
        end
      end)

    case result do
      {:ok, :ok} -> :ok
      {:error, reason} -> classify_start_error(reason, workflow, namespace, idempotency_key)
    end
  end

  # Insert the run row already leased, in one transaction, so no concurrent
  # dispatcher can claim the fresh row before the starting engine acquires its
  # lease (the fresh-start steal race). The row only becomes visible with the
  # lease fully set.
  defp insert_run_with_lease(
         changeset,
         run_id,
         lease_opts,
         workflow,
         namespace,
         idempotency_key
       ) do
    owner = Keyword.fetch!(lease_opts, :owner)
    ttl_seconds = Keyword.get(lease_opts, :ttl_seconds, 30)

    result =
      transaction(fn ->
        Continuum.Runtime.ScheduleClaim.consume!(repo(), lease_opts[:schedule_claim], changeset)
        reserve_ingress_key!(namespace, workflow, idempotency_key, run_id)

        with {:ok, run} <-
               insert_incarnation(Ecto.Changeset.change(changeset, %{lease_owner: owner})),
             {:ok, token} <- lease_fresh_run(run_id, ttl_seconds) do
          {token, run.start_id}
        else
          {:error, reason} -> repo().rollback(reason)
        end
      end)

    case result do
      {:ok, {token, start_id}} ->
        Telemetry.execute([:continuum, :lease, :acquired], %{}, %{
          run_id: run_id,
          owner: owner,
          lease_token: token
        })

        {:ok,
         %Continuum.Runtime.Lease{run_id: run_id, owner: owner, token: token, start_id: start_id}}

      {:error, reason} ->
        classify_start_error(reason, workflow, namespace, idempotency_key)
    end
  end

  defp lease_fresh_run(run_id, ttl_seconds) do
    case SQL.dialect(repo()) do
      :postgres ->
        with {:ok, %{rows: [[token]]}} <-
               repo().query(
                 """
                 UPDATE continuum_runs
                 SET lease_token = nextval('continuum_lease_token_seq'),
                     lease_acquired_at = clock_timestamp(),
                     lease_heartbeat_at = clock_timestamp(),
                     lease_expires_at = now() + make_interval(secs => $2)
                 WHERE id = $1::text::uuid
                 RETURNING lease_token
                 """,
                 [run_id, ttl_seconds]
               ) do
          {:ok, token}
        end

      :sqlite ->
        token = SQL.next_lease_token!(repo())
        now = SQL.utc_now()

        {1, _} =
          repo().update_all(from(r in Run, where: r.id == ^run_id),
            set: [
              lease_token: token,
              lease_acquired_at: now,
              lease_heartbeat_at: now,
              lease_expires_at: SQL.add_utc(now, ttl_seconds, :second)
            ]
          )

        {:ok, token}
    end
  end

  defp reserve_ingress_key!(namespace, workflow, key, run_id) do
    case reserve_ingress_key(namespace, workflow, key, run_id) do
      :ok -> :ok
      {:existing, existing_id} -> repo().rollback({:already_started, existing_id})
      {:error, reason} -> repo().rollback(reason)
    end
  end

  defp reserve_ingress_key(_namespace, _workflow, nil, _run_id), do: :ok

  defp reserve_ingress_key(namespace, workflow, idempotency_key, run_id) do
    now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

    case repo().insert_all(
           RunIngressKey,
           [
             %{
               namespace: namespace,
               workflow: workflow,
               idempotency_key: idempotency_key,
               run_id: run_id,
               created_at: now
             }
           ],
           on_conflict: :nothing
         ) do
      {1, _rows} ->
        :ok

      {0, _rows} ->
        reservation =
          repo().one(
            from(k in RunIngressKey,
              left_join: r in Run,
              on: r.id == k.run_id,
              where:
                k.namespace == ^namespace and k.workflow == ^workflow and
                  k.idempotency_key == ^idempotency_key,
              select: {k.run_id, {r.id, r.namespace, r.workflow, r.idempotency_key}}
            )
          )

        # A previous release might already have allowed reuse, or an explicit
        # prune might have deleted the reservation after ON CONFLICT.
        case reservation do
          {id, {nil, _, _, _}} -> {:existing, id}
          {id, {_, ^namespace, ^workflow, ^idempotency_key}} -> {:existing, id}
          _ -> {:error, :idempotency_conflict}
        end
    end
  end

  defp classify_start_error(
         %Ecto.Changeset{} = changeset,
         workflow,
         namespace,
         idempotency_key
       )
       when is_binary(idempotency_key) do
    if ingress_key_conflict?(changeset) do
      existing_id =
        repo().one(
          from(r in Run,
            where:
              r.namespace == ^namespace and r.workflow == ^workflow and
                r.idempotency_key == ^idempotency_key,
            select: r.id
          )
        )

      if existing_id,
        do: {:error, {:already_started, existing_id}},
        else: {:error, :idempotency_conflict}
    else
      {:error, changeset}
    end
  end

  defp classify_start_error(reason, _workflow, _namespace, _idempotency_key),
    do: {:error, reason}

  defp ingress_key_conflict?(changeset) do
    Enum.any?(changeset.errors, fn
      {:idempotency_key, {_message, metadata}} ->
        metadata[:constraint_name] in [
          "continuum_runs_ingress_key_idx",
          Atom.to_string(@sqlite_ingress_key_constraint)
        ]

      _other ->
        false
    end)
  end

  defp workflow_metadata(workflow) do
    case Continuum.VersionRegistry.ensure_registered(workflow) do
      {:ok, metadata} ->
        %{workflow: metadata.workflow_string, version_hash: metadata.version_hash}

      {:error, reason} ->
        raise ArgumentError,
              "expected #{inspect(workflow)} to use Continuum.Workflow before starting a durable run, got: #{inspect(reason)}"
    end
  end

  defp normalize_attributes(nil), do: %{}

  defp normalize_attributes(attributes) when is_map(attributes) do
    case Jason.encode(attributes) do
      {:ok, json} ->
        Jason.decode!(json)

      {:error, reason} ->
        raise ArgumentError,
              "expected :attributes to be JSON-encodable map data, got: #{inspect(reason)}"
    end
  end

  defp normalize_attributes(other) do
    raise ArgumentError, "expected :attributes to be a map, got: #{inspect(other)}"
  end

  defp normalize_namespace(nil), do: "default"

  defp normalize_namespace(namespace) when is_binary(namespace) and byte_size(namespace) > 0,
    do: namespace

  defp normalize_namespace(other) do
    raise ArgumentError, "expected :namespace to be a non-empty binary, got: #{inspect(other)}"
  end

  defp normalize_ingress_key(nil), do: nil

  defp normalize_ingress_key(key)
       when is_binary(key) and byte_size(key) > 0 and byte_size(key) <= 255,
       do: key

  defp normalize_ingress_key(other) do
    raise ArgumentError,
          "expected :idempotency_key to be a non-empty binary of at most 255 bytes, got: #{inspect(other)}"
  end

  @impl true
  def append!(%Instance{} = instance, run_id, event, lease_token) do
    :ok = with_repo(instance, fn -> append_with_repo!(run_id, event, lease_token) end)
    maybe_snapshot_after_event(instance, run_id, event, lease_token)
  end

  defp append_with_repo!(run_id, event, lease_token) do
    {event_type, payload} = encode_event(event)

    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)

        seq = event[:seq] || next_seq(run_id)

        changeset =
          %Event{}
          |> Ecto.Changeset.change(%{
            run_id: run_id,
            seq: seq,
            event_type: event_type,
            payload: payload,
            inserted_at: DateTime.utc_now()
          })

        case repo().insert(changeset) do
          {:ok, _} -> :ok
          {:error, changeset} -> repo().rollback({:insert_failed, changeset})
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :append!, reason: reason
    end
  end

  @impl true
  def load(%Instance{} = instance, run_id) do
    with_repo(instance, fn -> load_with_repo(run_id) end)
  end

  defp load_with_repo(run_id) do
    events =
      repo().all(
        from(e in Event,
          where: e.run_id == ^run_id,
          order_by: [asc: e.seq]
        )
      )

    Enum.map(events, &decode_event/1)
  end

  @impl true
  def load_with_snapshot(%Instance{} = instance, run_id, lease_token) do
    with_repo(instance, fn -> load_with_snapshot_with_repo(run_id, lease_token) end)
  end

  defp load_with_snapshot_with_repo(run_id, lease_token) do
    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)

        snapshot = latest_snapshot(run_id)
        through_seq = if snapshot, do: snapshot.through_seq, else: -1
        {snapshot, load_events_after(run_id, through_seq)}
      end)

    case result do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise JournalError, op: :load_with_snapshot, reason: reason
    end
  end

  @doc """
  Read a run's snapshot and events for offline replay.

  The read-only sibling of `load_with_snapshot/3`: no row lock, no lease
  validation, no transaction. `load_with_snapshot/3` exists to hand a *resuming
  engine* a history it holds the lease for, so it must fence; `Continuum.Replay`
  holds no lease and must not disturb the one the run has.
  """
  @doc since: "0.8.0"
  def load_for_replay(%Instance{} = instance, run_id) do
    with_repo(instance, fn ->
      snapshot = latest_snapshot(run_id)
      through_seq = if snapshot, do: snapshot.through_seq, else: -1
      {snapshot, load_events_after(run_id, through_seq)}
    end)
  end

  @doc false
  def snapshot_source(%Instance{} = instance, run_id) do
    Continuum.Runtime.Journal.SnapshotStore.source(instance.repo, run_id)
  end

  @impl true
  def take_snapshot!(%Instance{} = instance, %Continuum.Snapshot{} = snapshot) do
    case take_snapshot!(instance, snapshot, nil) do
      :ok -> :ok
      {:error, :stale_snapshot} -> :ok
      {:error, reason} -> raise JournalError, op: :take_snapshot!, reason: reason
    end
  end

  @doc false
  def take_snapshot!(%Instance{} = instance, %Continuum.Snapshot{} = snapshot, source) do
    with_repo(instance, fn ->
      Continuum.Runtime.Journal.SnapshotStore.persist(
        repo(),
        snapshot,
        source,
        &take_snapshot_with_repo!/1
      )
    end)
  end

  defp take_snapshot_with_repo!(%Continuum.Snapshot{} = snapshot) do
    repo().insert_all(
      Snapshot,
      [
        %{
          run_id: snapshot.run_id,
          through_seq: snapshot.through_seq,
          version_hash: snapshot.version_hash,
          format_version: Continuum.Snapshot.format_version(),
          payload: Continuum.Snapshot.encode(snapshot),
          taken_at: snapshot.taken_at
        }
      ],
      on_conflict: :nothing,
      conflict_target: [:run_id, :through_seq]
    )

    :ok
  end

  def schedule_activity!(%Instance{} = instance, run_id, event, task, lease_token) do
    with_repo(instance, fn -> schedule_activity_with_repo!(run_id, event, task, lease_token) end)
  end

  defp schedule_activity_with_repo!(run_id, event, task, lease_token) do
    {event_type, payload} = encode_event(event)
    lineage_id = Map.get(task, :lineage_id, task.id)
    task = Map.put_new(task, :lineage_id, lineage_id)

    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)
        now = DateTime.utc_now()

        event_changeset =
          %Event{}
          |> Ecto.Changeset.change(%{
            run_id: run_id,
            seq: event.seq,
            event_type: event_type,
            payload: payload,
            inserted_at: now
          })

        task_changeset =
          %ActivityTask{}
          |> Ecto.Changeset.change(%{
            id: task.id,
            run_id: run_id,
            lineage_id: lineage_id,
            parent_task_id: Map.get(task, :parent_task_id),
            seq: task.seq,
            queue: Map.get(task, :queue, "default"),
            priority: Map.get(task, :priority, 0),
            mfa: encode_term(task),
            attempt: 1,
            state: "available"
          })
          |> stamp_sqlite_defaults([:scheduled_at, :available_at])

        with {:ok, _event} <- repo().insert(event_changeset),
             {:ok, _task} <- repo().insert(task_changeset) do
          :ok
        else
          {:error, changeset} -> repo().rollback({:activity_schedule_failed, changeset})
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :schedule_activity!, reason: reason
    end
  end

  @doc """
  Start a child workflow run and journal `child_started` to the parent.

  In one transaction (CAS-guarded by the parent's lease): insert the child run
  row with `parent_run_id`/`parent_command_id`/`correlation_id` set and append
  the `child_started` event to the parent's history. The child run is left
  runnable for the dispatcher to claim.
  """
  @impl true
  def start_child!(%Instance{} = instance, parent_run_id, child, lease_token) do
    with_repo(instance, fn -> start_child_with_repo!(parent_run_id, child, lease_token) end)
  end

  defp start_child_with_repo!(parent_run_id, child, lease_token) do
    metadata = workflow_metadata(child.workflow)
    {event_type, payload} = encode_event(child.started_event)
    now = DateTime.utc_now()

    result =
      transaction(fn ->
        parent = lock_and_load_run!(parent_run_id, lease_token)
        enforce_child_depth!(parent_run_id)

        child_changeset =
          %Run{}
          |> Ecto.Changeset.change(%{
            id: child.child_run_id,
            workflow: metadata.workflow,
            version_hash: metadata.version_hash,
            # Children inherit the parent's tenant scoping; without this a
            # namespaced parent's children silently land in "default".
            namespace: parent.namespace,
            attributes: parent.attributes,
            state: "running",
            input: encode_term(child.input, :input),
            parent_run_id: parent_run_id,
            parent_command_id: child.parent_command_id,
            correlation_id: child.child_run_id,
            trace_context: child.trace_context
          })
          |> stamp_sqlite_defaults([:started_at])

        event_changeset =
          %Event{}
          |> Ecto.Changeset.change(%{
            run_id: parent_run_id,
            seq: child.started_event.seq,
            event_type: event_type,
            payload: payload,
            inserted_at: now
          })

        with {:ok, _child} <- insert_descendant(child_changeset),
             {:ok, _event} <- repo().insert(event_changeset) do
          :ok
        else
          {:error, changeset} -> repo().rollback({:start_child_failed, changeset})
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :start_child!, reason: reason
    end
  end

  # The cancel cascade walks descendants down to :max_child_depth. Creation
  # must respect the same bound, or descendants deeper than the cascade can
  # never be reached by Continuum.cancel — fail loudly at start_child time
  # instead of silently outrunning the cascade.
  defp enforce_child_depth!(parent_run_id) do
    max_depth = max_child_depth()

    sql = """
    WITH RECURSIVE ancestors AS (
      SELECT id, parent_run_id, 0 AS depth FROM continuum_runs WHERE id = $1
      UNION ALL
      SELECT p.id, p.parent_run_id, a.depth + 1
      FROM continuum_runs p
      JOIN ancestors a ON p.id = a.parent_run_id
      WHERE a.depth < $2
    )
    SELECT max(depth) FROM ancestors
    """

    case SQL.query(repo(), sql, [SQL.uuid(repo(), parent_run_id), max_depth]) do
      {:ok, %{rows: [[parent_depth]]}} when is_integer(parent_depth) ->
        if parent_depth + 1 > max_depth do
          repo().rollback(
            {:max_child_depth_exceeded, depth: parent_depth + 1, max_child_depth: max_depth}
          )
        else
          :ok
        end

      _other ->
        :ok
    end
  end

  defp max_child_depth do
    Application.get_env(:continuum, :max_child_depth, 10)
  end

  @doc """
  Resolve a child's terminal state into the parent's history.

  Locks the parent (CAS by lease). If the child run is terminal, appends the
  matching `child_completed`/`child_failed`/`child_cancelled` event to the
  parent and returns the decoded outcome; otherwise returns `:pending`.
  """
  @impl true
  def await_child_terminal!(
        %Instance{} = instance,
        parent_run_id,
        child_run_id,
        command_id,
        seq,
        lease_token
      ) do
    with_repo(instance, fn ->
      await_child_terminal_with_repo!(parent_run_id, child_run_id, command_id, seq, lease_token)
    end)
  end

  defp await_child_terminal_with_repo!(parent_run_id, child_run_id, command_id, seq, lease_token) do
    result =
      transaction(fn ->
        parent = lock_and_load_run!(parent_run_id, lease_token)

        case child_terminal_state(parent, child_run_id, seq) do
          {:completed, child_result} ->
            event = %{
              type: :child_completed,
              child_run_id: child_run_id,
              result: child_result,
              command_id: command_id,
              seq: seq
            }

            {:completed, child_result, insert_event!(parent_run_id, event)}

          {:failed, error} ->
            event = %{
              type: :child_failed,
              child_run_id: child_run_id,
              error: error,
              command_id: command_id,
              seq: seq
            }

            {:failed, error, insert_event!(parent_run_id, event)}

          {:cancelled} ->
            event = %{
              type: :child_cancelled,
              child_run_id: child_run_id,
              command_id: command_id,
              seq: seq
            }

            {:cancelled, insert_event!(parent_run_id, event)}

          :pending ->
            :pending
        end
      end)

    case result do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise JournalError, op: :await_child_terminal!, reason: reason
    end
  end

  defp child_terminal_state(parent, child_run_id, seq) do
    # Follow a `continue_as_new` chain forward to its terminal run so a parent
    # never sees an intermediate `{:continued, _}` marker as the child result.
    terminal_id = follow_continued_chain(child_run_id)

    case repo().one(
           from(r in Run,
             where: r.id == ^terminal_id and r.parent_run_id == ^parent.id,
             select: {r.state, r.result, r.error}
           )
         ) do
      nil ->
        case RetryHistory.recorded_outcome(repo(), parent, child_run_id, seq) do
          {:ok, outcome} -> outcome
          {:error, reason} -> repo().rollback(reason)
        end

      {"completed", result, _error} ->
        # The parent lock prevents another continuation while the child
        # is inspected. At the tip, even {:continued, id} is user data.
        {:completed, decode_term(result)}

      {"cancelled", _result, _error} ->
        {:cancelled}

      # Classified by run *state*: a child that legitimately failed with the
      # user error term :cancelled is a failure, not a cancellation.
      {"failed", _result, error} ->
        {:failed, decode_term(error)}

      {_state, _result, _error} ->
        :pending
    end
  end

  @doc """
  Resolve a run id to the live tip of its `continue_as_new` chain.

  External callers hold the chain-root id; a run with no successor resolves
  to itself. Used by signal delivery, cancel, and await so operations on a
  continued run reach the current incarnation instead of the dead root.
  """
  def resolve_chain_tip(%Instance{} = instance, run_id) do
    with_repo(instance, fn -> follow_continued_chain(run_id) end)
  end

  defp chain_tip_sql do
    """
    WITH RECURSIVE chain AS (
      SELECT id, 0 AS depth FROM continuum_runs WHERE id = $1
      UNION ALL
      SELECT c.id, ch.depth + 1
      FROM continuum_runs c
      JOIN chain ch ON c.continued_from_run_id = ch.id
    ), candidates AS (
      SELECT id, depth, 1 AS rooted FROM chain
      UNION ALL
      SELECT r.id, 0 AS depth, 0 AS rooted
      FROM continuum_runs r
      WHERE r.correlation_id = $1
        AND NOT EXISTS (
          SELECT 1 FROM continuum_runs successor
          WHERE successor.continued_from_run_id = r.id
        )
    )
    SELECT id
    FROM candidates
    ORDER BY rooted DESC, depth DESC, id DESC
    LIMIT 1
    """
  end

  defp follow_continued_chain(run_id) do
    sql = "SELECT #{SQL.text_id(repo(), "id")} FROM (#{chain_tip_sql()}) AS tip"

    case SQL.query(repo(), sql, [SQL.uuid(repo(), run_id)]) do
      {:ok, %{rows: [[terminal_id]]}} -> terminal_id
      _ -> run_id
    end
  end

  # Resolve the address and read the tip's identity in one statement. When
  # following a continuation, also verify the start we were waiting for.
  # A separate lookup by UUID could already see an unrelated new root.
  @doc false
  def resolve_target(%Instance{repo: repo}, run_id, namespace, expected_start_id \\ nil) do
    {guard, params} =
      if expected_start_id do
        token = if SQL.sqlite?(repo), do: {:blob, expected_start_id}, else: expected_start_id

        {"WHERE EXISTS (SELECT 1 FROM continuum_runs WHERE id = $1 AND start_id = $2)",
         [SQL.uuid(repo, run_id), token]}
      else
        {"", [SQL.uuid(repo, SQL.normalize_id(repo, run_id))]}
      end

    sql = """
    SELECT #{SQL.text_id(repo, "r.id")}, r.start_id, r.namespace, r.workflow, r.version_hash
    FROM continuum_runs r JOIN (#{chain_tip_sql()}) AS tip ON r.id = tip.id
    #{guard}
    """

    case SQL.query(repo, sql, params) do
      {:ok, %{rows: [[id, start_id, current, workflow, hash]]}}
      when is_binary(start_id) and (is_nil(namespace) or namespace == current) ->
        {:ok,
         %{id: id, start_id: start_id, namespace: current, workflow: workflow, version_hash: hash}}

      {:ok, _} ->
        {:error, :not_found}

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Complete the current run as `{:continued, next_run_id}` and insert the fresh
  continuation run, in one lease-CAS-guarded transaction.

  The new run carries `continued_from_run_id`, the chain's `correlation_id`
  (the chain root's id), and any `parent_run_id`/`parent_command_id` so a
  continued child stays a child.
  """
  def continue_as_new!(
        %Instance{} = instance,
        run_id,
        next_run_id,
        next_input,
        event,
        lease_token
      ) do
    with_repo(instance, fn ->
      continue_as_new_with_repo!(run_id, next_run_id, next_input, event, lease_token)
    end)
  end

  defp continue_as_new_with_repo!(run_id, next_run_id, next_input, event, lease_token) do
    {event_type, payload} = encode_event(event)
    now = DateTime.utc_now()

    result =
      transaction(fn ->
        # Lock our parent before our own row, the same parent-before-child
        # order the cancel cascade takes (see lock_parent_first/1). A
        # concurrent Continuum.cancel of an ancestor then serializes against
        # us on the shared parent lock: it either clears our lease before we
        # validate it (we roll back here) or observes the successor as a
        # freshly-locked descendant of the parent. Without this the successor
        # is parented to a row the cascade locked under only the root's lock
        # and escapes cancellation (audit F3).
        lock_parent_first(run_id)
        run = repo().one(for_update(from(r in Run, where: r.id == ^run_id)))

        case run do
          nil ->
            repo().rollback({:run_not_found, run_id})

          %Run{state: state} when state not in ["running", "suspended"] ->
            repo().rollback({:run_not_active, state})

          %Run{} = run ->
            :ok = validate_lease!(run, lease_token)
            correlation = run.correlation_id || run.id
            {next_workflow, next_version_hash} = successor_workflow_version(run)

            event_changeset =
              %Event{}
              |> Ecto.Changeset.change(%{
                run_id: run_id,
                seq: event.seq,
                event_type: event_type,
                payload: payload,
                inserted_at: now
              })

            next_changeset =
              %Run{}
              |> Ecto.Changeset.change(%{
                id: next_run_id,
                workflow: next_workflow,
                version_hash: next_version_hash,
                # The successor is the same logical process: keep its tenant
                # scoping instead of resetting to the schema defaults.
                namespace: run.namespace,
                attributes: run.attributes,
                state: "running",
                input: encode_term(next_input, :input),
                correlation_id: correlation,
                continued_from_run_id: run_id,
                parent_run_id: run.parent_run_id,
                parent_command_id: run.parent_command_id,
                trace_context: run.trace_context,
                # A durable cancel request addresses the logical chain, not
                # one iteration: continuing must not let an acknowledged
                # cancel evaporate before the owner's next heartbeat sees it.
                cancel_requested_at: run.cancel_requested_at
              })
              |> stamp_sqlite_defaults([:started_at])

            with {:ok, _event} <- repo().insert(event_changeset),
                 {:ok, _next} <- insert_descendant(next_changeset),
                 :ok <-
                   cas_update_run(run_id, lease_token, %{
                     state: "completed",
                     result: encode_term({:continued, next_run_id}),
                     correlation_id: correlation,
                     completed_at: now
                   }) do
              set_terminal_retention!(run_id)

              # A ChildRef can be passed to the successor even after the
              # child finished. Transfer the whole relationship under the
              # parent lock so lookup, pruning and cancellation agree.
              repo().update_all(
                from(r in Run,
                  where: r.parent_run_id == ^run_id and r.namespace == ^run.namespace
                ),
                set: [parent_run_id: next_run_id]
              )

              # Undelivered signals move to the successor's mailbox — external
              # signalers address the logical chain, not this incarnation, and
              # the predecessor can never consume them once terminal.
              repo().update_all(
                from(s in Signal, where: s.run_id == ^run_id and s.delivered == false),
                set: [run_id: next_run_id]
              )

              correlation
            else
              {:error, changeset} -> repo().rollback({:continue_as_new_failed, changeset})
            end
        end
      end)

    case result do
      {:ok, correlation} ->
        correlation

      {:error, reason} ->
        raise JournalError, op: :continue_as_new!, reason: reason
    end
  end

  # The successor starts with empty history, so any loaded version is
  # replay-safe. Stamp it with the workflow's currently loaded version instead
  # of pinning the predecessor's hash — a pinned chain never picks up deploys
  # and goes unknown-version once the old module is gone.
  defp successor_workflow_version(run) do
    workflow_module = DurableTerm.module_from_binary!(run.workflow, :workflow)

    case Continuum.VersionRegistry.ensure_registered(workflow_module) do
      {:ok, metadata} -> {metadata.workflow_string, metadata.version_hash}
      {:error, _reason} -> {run.workflow, run.version_hash}
    end
  end

  @doc """
  Schedule a compensation activity task.

  Reuses the activity-task append path: the `compensation_scheduled` event and
  the worker task are inserted under the run lease in one transaction. The task
  carries `kind: :compensation` and `target_activity_id` so the worker journals
  `compensation_completed`/`compensation_failed` on completion.
  """
  def schedule_compensation!(%Instance{} = instance, run_id, event, task, lease_token) do
    with_repo(instance, fn -> schedule_activity_with_repo!(run_id, event, task, lease_token) end)
  end

  def schedule_compensations!(%Instance{} = instance, run_id, scheduled, lease_token) do
    with_repo(instance, fn ->
      schedule_activity_batch_with_repo!(run_id, scheduled, lease_token, :compensation)
    end)
  end

  @doc """
  Schedule a batch of activities and their events under one run lock.

  The same transaction as `schedule_compensations!/4`, parameterized by kind:
  every event and task in `scheduled` lands, or none of them does. A batch that
  committed halfway would replay as a batch whose members disagree about
  whether they were ever scheduled.
  """
  @doc since: "0.8.0"
  def schedule_activity_batch!(%Instance{} = instance, run_id, scheduled, lease_token) do
    with_repo(instance, fn ->
      schedule_activity_batch_with_repo!(run_id, scheduled, lease_token, :activity)
    end)
  end

  defp schedule_activity_batch_with_repo!(run_id, scheduled, lease_token, kind) do
    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)
        now = DateTime.utc_now()

        Enum.each(scheduled, fn %{event: event, task: task} ->
          {event_type, payload} = encode_event(event)
          lineage_id = Map.get(task, :lineage_id, task.id)
          task = Map.put_new(task, :lineage_id, lineage_id)

          event_changeset =
            %Event{}
            |> Ecto.Changeset.change(%{
              run_id: run_id,
              seq: event.seq,
              event_type: event_type,
              payload: payload,
              inserted_at: now
            })

          task_changeset =
            %ActivityTask{}
            |> Ecto.Changeset.change(%{
              id: task.id,
              run_id: run_id,
              lineage_id: lineage_id,
              parent_task_id: Map.get(task, :parent_task_id),
              seq: task.seq,
              queue: Map.get(task, :queue, "default"),
              priority: Map.get(task, :priority, 0),
              mfa: encode_term(task),
              attempt: 1,
              state: "available"
            })
            |> stamp_sqlite_defaults([:scheduled_at, :available_at])

          with {:ok, _event} <- repo().insert(event_changeset),
               {:ok, _task} <- repo().insert(task_changeset) do
            :ok
          else
            {:error, changeset} ->
              repo().rollback({:"#{kind}_batch_schedule_failed", changeset})
          end
        end)

        :ok
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :"schedule_#{kind}_batch!", reason: reason
    end
  end

  def complete_compensation_task!(%Instance{} = instance, task, result, lease_token, opts \\ []) do
    with_repo(instance, fn ->
      complete_compensation_task_with_repo!(task, result, lease_token, opts)
    end)
  end

  defp complete_compensation_task_with_repo!(task, result, lease_token, opts) do
    DurableTerm.validate!(result, :activity_result)
    idempotency = Keyword.get(opts, :idempotency)

    tx_result =
      transaction(fn ->
        lock_and_validate_active_run!(task.run_id, lease_token)
        lock_and_validate_activity_task!(task)

        committed_result = maybe_commit_idempotency_result(task, result, idempotency)
        event = compensation_completed_event(task, committed_result)

        with %{} <- insert_event!(task.run_id, event),
             :ok <- record_activity_attempt!(task, "completed", nil),
             {1, _} <-
               repo().update_all(
                 from(t in ActivityTask,
                   where:
                     t.id == ^task.id and t.run_id == ^task.run_id and t.state == "leased" and
                       t.lease_owner == ^task.lease_owner and t.attempt == ^task.attempt
                 ),
                 set: [
                   state: "completed",
                   result: encode_term(committed_result, :activity_result)
                 ]
               ) do
          mark_run_wake_pending!(task.run_id, lease_token)
          :ok
        else
          {0, _} -> repo().rollback({:compensation_task_result_failed, :task_lease_mismatch})
        end
      end)

    case tx_result do
      {:ok, :ok} ->
        Snapshotter.maybe_snapshot(task.instance, task.run_id, lease_token, __MODULE__)
        :ok

      {:error, reason} ->
        raise JournalError, op: :complete_compensation_task!, reason: reason
    end
  end

  defp compensation_completed_event(task, result) do
    %{
      type: :compensation_completed,
      target_activity_id: task.target_activity_id,
      result: result,
      command_id: Map.get(task, :command_id),
      seq: compensation_terminal_seq(task)
    }
  end

  def fail_compensation_task!(%Instance{} = instance, task, error, lease_token) do
    with_repo(instance, fn ->
      event = %{
        type: :compensation_failed,
        target_activity_id: task.target_activity_id,
        error: error,
        attempt: task.attempt,
        command_id: Map.get(task, :command_id),
        seq: compensation_terminal_seq(task)
      }

      activity_task_result!(
        task,
        event,
        [state: "discarded", error: encode_term(error)],
        lease_token
      )
    end)
  end

  def get_activity_result(%Instance{} = instance, activity_module, idempotency_key) do
    with_repo(instance, fn -> get_activity_result_with_repo(activity_module, idempotency_key) end)
  end

  defp get_activity_result_with_repo(activity_module, idempotency_key) do
    activity_module = activity_module_key(activity_module)

    case repo().one(
           from(r in ActivityResult,
             where:
               r.activity_module == ^activity_module and r.idempotency_key == ^idempotency_key
           )
         ) do
      nil -> :miss
      %ActivityResult{} = result -> {:ok, decode_term(result.result)}
    end
  end

  def complete_activity_task!(%Instance{} = instance, task, result, lease_token, opts \\ []) do
    with_repo(instance, fn ->
      complete_activity_task_with_repo!(task, result, lease_token, opts)
    end)
  end

  defp complete_activity_task_with_repo!(task, result, lease_token, opts) do
    DurableTerm.validate!(result, :activity_result)
    idempotency = Keyword.get(opts, :idempotency)

    tx_result =
      transaction(fn ->
        lock_and_validate_active_run!(task.run_id, lease_token)
        lock_and_validate_activity_task!(task)

        committed_result = maybe_commit_idempotency_result(task, result, idempotency)
        event = activity_completed_event(task, committed_result)

        with %{} <- insert_event!(task.run_id, event),
             :ok <- record_activity_attempt!(task, "completed", nil),
             {1, _} <-
               repo().update_all(
                 from(t in ActivityTask,
                   where:
                     t.id == ^task.id and t.run_id == ^task.run_id and t.state == "leased" and
                       t.lease_owner == ^task.lease_owner
                 ),
                 set: [
                   state: "completed",
                   result: encode_term(committed_result, :activity_result)
                 ]
               ) do
          mark_run_wake_pending!(task.run_id, lease_token)
          :ok
        else
          {0, _} -> repo().rollback({:activity_task_result_failed, :task_lease_mismatch})
        end
      end)

    case tx_result do
      {:ok, :ok} ->
        Snapshotter.maybe_snapshot(task.instance, task.run_id, lease_token, __MODULE__)
        :ok

      {:error, reason} ->
        raise JournalError, op: :activity_task_result!, reason: reason
    end
  end

  defp activity_completed_event(task, result) do
    %{
      type: :activity_completed,
      mfa: task.mfa,
      payload: result,
      command_id: Map.get(task, :command_id),
      seq: activity_terminal_seq(task)
    }
  end

  def fail_activity_task!(%Instance{} = instance, task, error, lease_token) do
    with_repo(instance, fn -> fail_activity_task_with_repo!(task, error, lease_token) end)
  end

  defp fail_activity_task_with_repo!(task, error, lease_token) do
    event = %{
      type: :activity_failed,
      mfa: task.mfa,
      error: error,
      attempt: task.attempt,
      command_id: Map.get(task, :command_id),
      seq: activity_terminal_seq(task)
    }

    activity_task_result!(
      task,
      event,
      [state: "discarded", error: encode_term(error)],
      lease_token
    )
  end

  def retry_activity_task!(%Instance{} = instance, task, error, backoff_ms, lease_token) do
    with_repo(instance, fn ->
      retry_activity_task_with_repo!(task, error, backoff_ms, lease_token)
    end)
  end

  @doc false
  def retry_discarded_activity!(%Instance{} = instance, task_id, policy, operator, reason) do
    with_repo(instance, fn ->
      retry_discarded_activity_with_repo!(task_id, policy, operator, reason)
    end)
  end

  defp retry_discarded_activity_with_repo!(task_id, policy, operator, reason) do
    result =
      SQL.history_transaction(repo(), fn ->
        task = repo().one(for_update(from(t in ActivityTask, where: t.id == ^task_id)))

        if is_nil(task), do: repo().rollback(:activity_task_not_found)
        if task.state not in ["discarded", "dead_lettered"], do: repo().rollback(:not_discarded)

        source = decode_term(task.mfa)

        if Map.get(source, :kind) == :compensation do
          repo().rollback(:compensation_retry_not_supported)
        end

        if Map.get(source, :parallel_batch?, false) do
          repo().rollback(:activity_batch_retry_not_supported)
        end

        lineage_id = task.lineage_id || task.id

        if repo().exists?(from(t in ActivityTask, where: t.parent_task_id == ^task.id)) do
          repo().rollback(:already_retried)
        end

        lock_parent_first(task.run_id)
        run = repo().one(for_update(from(r in Run, where: r.id == ^task.run_id)))

        cond do
          is_nil(run) -> repo().rollback(:run_not_found)
          run.state != "failed" -> repo().rollback({:run_not_failed, run.state})
          not is_nil(run.parent_run_id) -> repo().rollback(:child_run_retry_not_supported)
          true -> :ok
        end

        prefix =
          case RetryHistory.validate(repo(), run, task, true) do
            {:ok, prefix} -> prefix
            {:error, reason} -> repo().rollback(reason)
          end

        successor_id = Ecto.UUID.generate()
        retry_seq = task.seq + 2

        successor =
          source
          |> Map.merge(%{
            id: successor_id,
            seq: retry_seq,
            lineage_id: lineage_id,
            parent_task_id: task.id,
            retry: Continuum.Activity.Policy.retry_options(policy),
            timeout_ms: policy.timeout_ms,
            heartbeat_timeout_ms: Map.get(policy, :heartbeat_timeout_ms),
            idempotency_key: policy.idempotency_key
          })

        retry_event = %{
          type: :activity_retry_scheduled,
          task_id: successor_id,
          parent_task_id: task.id,
          lineage_id: lineage_id,
          mfa: Map.fetch!(source, :mfa),
          retry_policy: policy,
          operator: operator,
          reason: reason,
          command_id: Map.get(source, :command_id),
          seq: retry_seq
        }

        {event_type, payload} = encode_event(retry_event)
        now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

        # The claim compares available_at with the database clock; stamping it
        # from the application clock left the successor briefly unclaimable
        # whenever that clock ran ahead of the database's.
        available_at = db_now()

        repo().insert!(%Event{
          run_id: task.run_id,
          seq: retry_seq,
          event_type: event_type,
          payload: payload,
          inserted_at: now
        })

        repo().insert!(%ActivityTask{
          id: successor_id,
          run_id: task.run_id,
          lineage_id: lineage_id,
          parent_task_id: task.id,
          seq: retry_seq,
          queue: Map.get(source, :queue, "default"),
          priority: Map.get(source, :priority, 0),
          mfa: encode_term(successor),
          attempt: 1,
          state: "available",
          scheduled_at: available_at,
          available_at: available_at
        })

        repo().insert!(%Continuum.Schema.ActivityOperation{
          id: Ecto.UUID.generate(),
          task_id: task.id,
          successor_task_id: successor_id,
          run_id: task.run_id,
          lineage_id: lineage_id,
          action: "manual_retry",
          classification: "retryable",
          operator: operator,
          reason: reason,
          retry_policy: encode_term(policy),
          inserted_at: now
        })

        repo().delete_all(
          from(s in Snapshot, where: s.run_id == ^task.run_id and s.through_seq >= ^task.seq)
        )

        if prefix, do: take_snapshot_with_repo!(prefix)

        {1, _} =
          repo().update_all(
            from(r in Run, where: r.id == ^task.run_id and r.state == "failed"),
            set: [
              state: "suspended",
              result: nil,
              error: nil,
              error_stacktrace: nil,
              completed_at: nil,
              lease_owner: nil,
              lease_token: nil,
              lease_expires_at: nil,
              next_wakeup_at: nil,
              retention_until: nil
            ]
          )

        %{successor_task_id: successor_id, lineage_id: lineage_id, run_id: task.run_id}
      end)

    result
  end

  defp retry_activity_task_with_repo!(task, error, backoff_ms, lease_token) do
    backoff_seconds = backoff_ms / 1_000
    next_attempt = task.attempt + 1
    encoded_error = encode_term(error)

    result =
      transaction(fn ->
        lock_and_validate_active_run!(task.run_id, lease_token)
        lock_and_validate_activity_task!(task)
        :ok = record_activity_attempt!(task, "retrying", error)

        # available_at is computed on the database clock so the claim
        # comparison (also DB time) measures the intended backoff regardless
        # of app/DB clock skew.
        query =
          from(t in ActivityTask,
            where:
              t.id == ^task.id and t.run_id == ^task.run_id and t.state == "leased" and
                t.lease_owner == ^task.lease_owner and t.attempt == ^task.attempt,
            update: [
              set: [
                state: "available",
                attempt: ^next_attempt,
                lease_owner: nil,
                lease_expires_at: nil,
                error: ^encoded_error
              ]
            ]
          )

        query =
          case SQL.dialect(repo()) do
            :postgres ->
              update(query,
                set: [
                  available_at:
                    fragment("clock_timestamp() + make_interval(secs => ?)", ^backoff_seconds)
                ]
              )

            :sqlite ->
              available_at = SQL.add_utc(SQL.utc_now(), backoff_ms, :millisecond)
              update(query, set: [available_at: ^available_at])
          end

        case repo().update_all(query, []) do
          {1, _} -> :ok
          {0, _} -> repo().rollback({:activity_task_retry_failed, :task_lease_mismatch})
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :retry_activity_task!, reason: reason
    end
  end

  def cancel_run!(%Instance{} = instance, run_id, lease_token, namespace \\ nil) do
    with_repo(instance, fn ->
      cancel_run_with_instance!(run_id, lease_token, instance, namespace)
    end)
  end

  defp cancel_run_with_instance!(run_id, lease_token, instance, namespace) do
    result =
      transaction(fn ->
        # Same lock order as the cascade (parent before child): take our own
        # parent's row lock first so cancel and child-completion cannot
        # deadlock AB-BA.
        lock_parent_first(run_id)
        lock_and_validate_active_run!(run_id, lease_token, namespace)

        repo().update_all(
          from(t in ActivityTask,
            where: t.run_id == ^run_id and t.state in ["available", "leased"]
          ),
          set: [
            state: "discarded",
            lease_owner: nil,
            lease_expires_at: nil,
            error: encode_term(:cancelled)
          ]
        )

        repo().update_all(
          from(t in Timer, where: t.run_id == ^run_id and t.fired == false),
          set: [fired: true]
        )

        # Cascade: cancel all in-flight descendant child runs, bounded by depth.
        cancelled_descendants = cancel_descendants!(run_id)

        case repo().update_all(
               leased_run_query(run_id, lease_token),
               set: [
                 state: "cancelled",
                 error: encode_term(:cancelled),
                 completed_at: DateTime.utc_now(),
                 next_wakeup_at: nil,
                 lease_owner: nil,
                 lease_token: nil,
                 lease_expires_at: nil
               ]
             ) do
          {1, _} ->
            set_terminal_retention!(run_id)
            {maybe_wake_parent(run_id), cancelled_descendants}

          {0, _} ->
            repo().rollback({:cancel_failed, :lease_mismatch})
        end
      end)

    case result do
      {:ok, {parent_run_id, cancelled_descendants}} ->
        # Single broadcaster, single canonical state. Cascade-cancelled
        # descendants broadcast too, so their awaiters don't block for the
        # full timeout.
        Continuum.Runtime.Engine.broadcast_run_finished(instance, run_id, :cancelled, :cancelled)

        Enum.each(cancelled_descendants, fn descendant_id ->
          Continuum.Runtime.Engine.broadcast_run_finished(
            instance,
            descendant_id,
            :cancelled,
            :cancelled
          )
        end)

        wake_parent(instance, parent_run_id)
        :ok

      {:error, :not_found} ->
        {:error, :not_found}

      {:error, reason} ->
        raise JournalError, op: :cancel_run!, reason: reason
    end
  end

  # Returns the ids of the descendants that were actually flipped, so the
  # caller can broadcast their termination after commit.
  defp cancel_descendants!(run_id) do
    case descendant_run_ids(run_id) do
      [] ->
        []

      descendant_ids ->
        cancelled = encode_term(:parent_cancelled)
        now = DateTime.utc_now()

        repo().update_all(
          from(t in ActivityTask,
            where: t.run_id in ^descendant_ids and t.state in ["available", "leased"]
          ),
          set: [state: "discarded", lease_owner: nil, lease_expires_at: nil, error: cancelled]
        )

        repo().update_all(
          from(t in Timer, where: t.run_id in ^descendant_ids and t.fired == false),
          set: [fired: true]
        )

        # Clear the lease so any live descendant engine fails its next write and
        # stops cleanly — no post-cancel child events can be appended.
        {_count, flipped} =
          repo().update_all(
            from(r in Run,
              where: r.id in ^descendant_ids and r.state in ["running", "suspended"],
              select: r.id
            ),
            set: [
              state: "cancelled",
              error: cancelled,
              completed_at: now,
              next_wakeup_at: nil,
              lease_owner: nil,
              lease_token: nil,
              lease_expires_at: nil
            ]
          )

        flipped = flipped || []
        Enum.each(flipped, &set_terminal_retention!/1)
        flipped
    end
  end

  # Cancel's cascade locks parent rows before child rows; completion paths
  # must take the same order (see complete!/fail!) or the two transactions
  # deadlock AB-BA. Locking a missing/parentless run is a no-op.
  defp lock_parent_first(run_id) do
    case repo().one(from(r in Run, where: r.id == ^run_id, select: r.parent_run_id)) do
      nil ->
        :ok

      parent_run_id ->
        repo().one(for_update(from(r in Run, where: r.id == ^parent_run_id, select: r.id)))

        :ok
    end
  end

  # Collect the run ids the cascade will cancel, locking each generation with
  # FOR UPDATE before reading the next. The previous implementation snapshotted
  # the whole subtree with an unlocked recursive CTE under only the root's
  # lock; a concurrent continue_as_new!/start_child! could then commit a new
  # descendant after the snapshot and before the final update_all, and that run
  # escaped cancellation entirely (audit F3). Locking generation-by-generation
  # forces any in-flight creator to serialize on its parent row: it either
  # blocks until we cancel its parent (then fails its own lease/state
  # validation) or has already committed and is seen by the next generation's
  # locking read. Lock order is strictly parent-before-child, matching the rest
  # of the cancel/completion paths, so no AB-BA deadlock is introduced.
  defp descendant_run_ids(run_id) do
    collect_locked_descendants(run_id, [run_id], 1, max_child_depth(), [])
  end

  defp collect_locked_descendants(root_run_id, parent_ids, depth, max_depth, acc) do
    case lock_child_run_ids(parent_ids) do
      [] ->
        acc

      # One generation past the bound (legacy data or a lowered
      # :max_child_depth): these rows are NOT cancelled. Surface the
      # truncation loudly instead of a silent partial cancel.
      children when depth > max_depth ->
        Logger.error(
          "Continuum cancel cascade for run #{root_run_id} truncated at depth " <>
            "#{max_depth}: #{length(children)}+ deeper descendant(s) keep running"
        )

        Telemetry.execute(
          [:continuum, :run, :cancel_cascade_truncated],
          %{count: length(children)},
          %{run_id: root_run_id, max_child_depth: max_depth}
        )

        acc

      children ->
        collect_locked_descendants(
          root_run_id,
          children,
          depth + 1,
          max_depth,
          acc ++ children
        )
    end
  end

  defp lock_child_run_ids([]), do: []

  defp lock_child_run_ids(parent_ids) do
    repo().all(
      for_update(
        from(r in Run,
          join: parent in Run,
          on: parent.id == r.parent_run_id and parent.namespace == r.namespace,
          where: r.parent_run_id in ^parent_ids,
          order_by: r.id,
          select: r.id
        )
      )
    )
  end

  defp maybe_wake_parent(run_id) do
    case repo().one(
           from(r in Run, where: r.id == ^run_id, select: {r.parent_run_id, r.namespace})
         ) do
      {nil, _} ->
        nil

      {parent_run_id, namespace} ->
        {updated, _} =
          repo().update_all(
            from(r in Run, where: r.id == ^parent_run_id and r.namespace == ^namespace),
            set: [next_wakeup_at: DateTime.utc_now() |> DateTime.truncate(:microsecond)]
          )

        if updated == 1 do
          notify("continuum_run_wake", parent_run_id)
          parent_run_id
        end
    end
  end

  defp wake_parent(_instance, nil), do: :ok

  defp wake_parent(instance, parent_run_id),
    do: Continuum.Runtime.Engine.wake(instance, parent_run_id)

  defp run_in_transaction!(fun) do
    case transaction(fun) do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise JournalError, op: :transaction, reason: reason
    end
  end

  def schedule_timer!(%Instance{} = instance, run_id, event, timer, lease_token) do
    with_repo(instance, fn -> schedule_timer_with_repo!(run_id, event, timer, lease_token) end)
  end

  defp schedule_timer_with_repo!(run_id, event, timer, lease_token) do
    {event_type, payload} = encode_event(event)

    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)

        event_changeset =
          %Event{}
          |> Ecto.Changeset.change(%{
            run_id: run_id,
            seq: event.seq,
            event_type: event_type,
            payload: payload,
            inserted_at: DateTime.utc_now()
          })

        timer_changeset =
          %Timer{}
          |> Ecto.Changeset.change(%{
            id: timer.id,
            run_id: run_id,
            fires_at: timer.fires_at,
            fired: false,
            owner_seq: event.seq
          })

        with {:ok, _event} <- repo().insert(event_changeset),
             {:ok, _timer} <- repo().insert(timer_changeset),
             :ok <- notify_timer_armed_with_repo(run_id, timer.fires_at),
             {1, _} <-
               repo().update_all(
                 leased_run_query(run_id, lease_token),
                 set: [next_wakeup_at: timer.fires_at]
               ) do
          :ok
        else
          {0, _} -> repo().rollback({:timer_schedule_failed, :lease_mismatch})
          {:error, changeset} -> repo().rollback({:timer_schedule_failed, changeset})
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :schedule_timer!, reason: reason
    end
  end

  @doc false
  def notify_timer_armed!(%Instance{} = instance, run_id, fires_at) do
    with_repo(instance, fn -> notify_timer_armed_with_repo(run_id, fires_at) end)
  end

  def schedule_signal_await!(%Instance{} = instance, run_id, event, lease_token) do
    with_repo(instance, fn -> schedule_signal_await_with_repo!(run_id, event, lease_token) end)
  end

  defp schedule_signal_await_with_repo!(run_id, event, lease_token) do
    {event_type, payload} = encode_event(event)

    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)
        now = DateTime.utc_now()

        changeset =
          %Event{}
          |> Ecto.Changeset.change(%{
            run_id: run_id,
            seq: event.seq,
            event_type: event_type,
            payload: payload,
            inserted_at: now
          })

        with {:ok, _event} <- repo().insert(changeset),
             :ok <- maybe_insert_signal_timeout_timer(run_id, event),
             :ok <- maybe_set_signal_timeout_wakeup(run_id, event, lease_token) do
          :ok
        else
          {:error, changeset} -> repo().rollback({:signal_await_failed, changeset})
          {0, _} -> repo().rollback({:signal_await_failed, :lease_mismatch})
        end
      end)

    case result do
      {:ok, :ok} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :schedule_signal_await!, reason: reason
    end
  end

  def resolve_signal_await(%Instance{} = instance, run_id, await_event, lease_token) do
    value =
      with_repo(instance, fn ->
        resolve_signal_await_with_repo(run_id, await_event, lease_token)
      end)

    maybe_snapshot_after_signal_resolution(instance, run_id, value, lease_token)
    value
  end

  @doc false
  def consume_pending_signal!(%Instance{} = instance, run_id, name, command_id, seq, lease_token) do
    value =
      with_repo(instance, fn ->
        consume_pending_signal_with_repo!(run_id, name, command_id, seq, lease_token)
      end)

    maybe_snapshot_after_signal_resolution(instance, run_id, value, lease_token)
    value
  end

  defp consume_pending_signal_with_repo!(run_id, name, command_id, seq, lease_token) do
    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)

        case pending_signal(run_id, name) do
          nil -> :none
          %Signal{} = signal -> consume_signal_row!(run_id, name, signal, command_id, seq)
        end
      end)

    case result do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise JournalError, op: :consume_pending_signal!, reason: reason
    end
  end

  defp resolve_signal_await_with_repo(run_id, await_event, lease_token) do
    result =
      transaction(fn ->
        lock_and_validate_run!(run_id, lease_token)

        case signal_await_winner(run_id, await_event) do
          :none -> consume_signal_or_timeout(run_id, await_event)
          result -> result
        end
      end)

    case result do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise JournalError, op: :resolve_signal_await, reason: reason
    end
  end

  @impl true
  def deliver_signal!(%Instance{} = instance, run_id, name, payload) do
    case deliver_signal!(instance, run_id, name, payload, []) do
      {:ok, delivered_run_id, _status} -> {:ok, delivered_run_id}
      {:error, _reason} = error -> error
    end
  end

  @impl true
  def deliver_signal!(%Instance{} = instance, run_id, name, payload, opts) do
    with_repo(instance, fn -> deliver_signal_with_repo!(run_id, name, payload, opts) end)
  end

  defp deliver_signal_with_repo!(run_id, name, payload, opts) do
    DurableTerm.validate!(payload, :signal)
    signal_name = Atom.to_string(name)
    delivery_id = normalize_delivery_id(Keyword.get(opts, :delivery_id))
    validated = opts[:validated_run]

    result =
      transaction(fn ->
        # Lock while walking the chain. If a concurrent continue_as_new wins,
        # this waits, sees the completed predecessor, and re-locks the
        # successor; if delivery wins, the later continue migrates the signal.
        case lock_signal_delivery_tip(run_id, opts[:namespace], validated) do
          %Run{state: state} when state not in ["running", "suspended"] ->
            :run_terminal

          :not_found ->
            :not_found

          %Run{} = tip
          when is_map(validated) and
                 (tip.workflow != validated.workflow or tip.version_hash != validated.version_hash) ->
            {:revalidate, Map.take(tip, [:id, :start_id, :namespace, :workflow, :version_hash])}

          %Run{id: delivered_run_id} = run ->
            # Compare delivery and await_any deadlines on the same clock,
            # even if a different node holds the engine lease.
            now = db_now()

            {inserted_count, _signals} =
              repo().insert_all(
                Signal,
                [
                  %{
                    run_id: delivered_run_id,
                    correlation_id: run.correlation_id || run.id,
                    name: signal_name,
                    delivery_id: delivery_id,
                    payload: encode_term(payload, :signal),
                    delivered: false,
                    inserted_at: now
                  }
                ],
                # Name the index explicitly. A bare `on_conflict: :nothing`
                # swallows a conflict on *any* unique constraint, so a future
                # index would silently drop the mailbox row while the case below
                # still reported success.
                on_conflict: :nothing,
                conflict_target:
                  {:unsafe_fragment,
                   "(correlation_id, name, delivery_id) WHERE delivery_id IS NOT NULL"}
              )

            cond do
              inserted_count == 0 and is_binary(delivery_id) ->
                {delivered_run_id, :duplicate}

              # Nothing was inserted and this delivery had no idempotency key, so
              # there is no mailbox row and nothing can ever consume the signal.
              # Reporting `:delivered` here would lose it silently.
              inserted_count == 0 ->
                repo().rollback({:signal_delivery_failed, :not_inserted})

              true ->
                with {_count, _} <-
                       repo().update_all(
                         from(r in Run, where: r.id == ^delivered_run_id),
                         set: [next_wakeup_at: now]
                       ),
                     :ok <- notify("continuum_signal", delivered_run_id) do
                  {delivered_run_id, :delivered}
                else
                  {:error, reason} -> repo().rollback({:signal_delivery_failed, reason})
                end
            end
        end
      end)

    case result do
      {:ok, {:revalidate, successor}} ->
        {:error, {:revalidate_signal, successor}}

      {:ok, {delivered_run_id, status}} ->
        SQL.after_commit(repo(), fn ->
          Telemetry.execute([:continuum, :signal, :delivered], %{}, %{
            run_id: delivered_run_id,
            signal_name: name,
            delivery_status: status,
            durable?: true
          })
        end)

        {:ok, delivered_run_id, status}

      {:ok, :not_found} ->
        {:error, :not_found}

      {:ok, :run_terminal} ->
        {:error, :run_terminal}

      {:error, reason} ->
        raise JournalError, op: :deliver_signal!, reason: reason
    end
  end

  defp normalize_delivery_id(nil), do: nil

  defp normalize_delivery_id(id)
       when is_binary(id) and byte_size(id) > 0 and byte_size(id) <= 255,
       do: id

  defp normalize_delivery_id(other) do
    raise ArgumentError,
          "expected :delivery_id to be a non-empty binary of at most 255 bytes, got: #{inspect(other)}"
  end

  defp lock_signal_delivery_tip(run_id, namespace, validated) do
    case repo().one(for_update(from(r in Run, where: r.id == ^run_id))) do
      nil when is_map(validated) ->
        :not_found

      nil ->
        case follow_continued_chain(run_id) do
          ^run_id -> :not_found
          archived_tip -> lock_signal_delivery_tip(archived_tip, namespace, nil)
        end

      %Run{} = run
      when is_map(validated) and
             (is_nil(run.start_id) or run.start_id != validated.start_id or
                run.namespace != validated.namespace or run.workflow != validated.workflow or
                run.version_hash != validated.version_hash) ->
        :not_found

      %Run{namespace: current} when not is_nil(namespace) and current != namespace ->
        :not_found

      %Run{state: "completed"} = run ->
        case follow_continued_chain(run_id) do
          ^run_id -> run
          successor -> lock_signal_delivery_tip(successor, run.namespace, nil)
        end

      %Run{} = run ->
        run
    end
  end

  def fire_timer!(%Instance{} = instance, run_id, timer_id, lease_token) do
    :ok = with_repo(instance, fn -> fire_timer_with_repo!(run_id, timer_id, lease_token) end)
    Snapshotter.maybe_snapshot(instance, run_id, lease_token, __MODULE__)
  end

  defp fire_timer_with_repo!(run_id, timer_id, lease_token) do
    result =
      transaction(fn ->
        # State and lease, not lease only: a cancel committing between the
        # wheel's claim and this fire must roll back as {:run_not_active, _}
        # instead of appending timer_fired to a terminal run's history.
        lock_and_validate_active_run!(run_id, lease_token)

        case timer_winner(run_id, timer_id) do
          {:pending, timer_event, winner_seq} ->
            winner_event = fire_pending_timer!(run_id, timer_id, timer_event, winner_seq)
            mark_timer_resolved(run_id, timer_id, lease_token)
            mark_run_wake_pending!(run_id, lease_token)
            {:ok, winner_event}

          {:already_fired, winner_event} ->
            mark_timer_resolved(run_id, timer_id, lease_token)
            mark_run_wake_pending!(run_id, lease_token)
            {:ok, winner_event}

          {:already_resolved, _winner_event} ->
            mark_timer_resolved(run_id, timer_id, lease_token)
            mark_run_wake_pending!(run_id, lease_token)
            :already_resolved

          :not_found ->
            repo().rollback({:timer_fire_failed, :not_found})

          :mismatch ->
            repo().rollback({:timer_fire_failed, :winner_mismatch})
        end
      end)

    case result do
      {:ok, _value} ->
        :ok

      {:error, reason} ->
        raise JournalError, op: :fire_timer!, reason: reason
    end
  end

  # Both the timer wheel and the engine hold the same run lock. If the
  # engine was down, an on-time mailbox row must still beat the deadline.
  defp fire_pending_timer!(run_id, timer_id, timer_event, seq) do
    case timer_event do
      %{type: :signal_awaited, name: names} when is_list(names) ->
        case take_pending_signal(run_id, timer_event) do
          {:ok, _payload, winner} -> winner
          :none -> insert_timer_winner!(run_id, timer_id, timer_event, seq)
        end

      _ ->
        insert_timer_winner!(run_id, timer_id, timer_event, seq)
    end
  end

  defp insert_timer_winner!(run_id, timer_id, event, seq) do
    insert_event!(run_id, %{
      type: :timer_fired,
      timer_id: timer_id,
      command_id: Map.get(event, :command_id),
      seq: seq
    })
  end

  def clear_next_wakeup!(%Instance{} = instance, run_id, lease_token) do
    with_repo(instance, fn -> clear_next_wakeup_with_repo!(run_id, lease_token) end)
  end

  defp clear_next_wakeup_with_repo!(run_id, lease_token) do
    cas_update_run(run_id, lease_token, %{next_wakeup_at: nil})
  end

  defp activity_task_result!(task, event, task_updates, lease_token) do
    result =
      transaction(fn ->
        lock_and_validate_active_run!(task.run_id, lease_token)
        lock_and_validate_activity_task!(task)

        with %{} <- insert_event!(task.run_id, event),
             :ok <-
               record_activity_attempt!(
                 task,
                 terminal_attempt_outcome(event),
                 Map.get(event, :error)
               ),
             {1, _} <-
               repo().update_all(
                 from(t in ActivityTask,
                   where:
                     t.id == ^task.id and t.run_id == ^task.run_id and t.state == "leased" and
                       t.lease_owner == ^task.lease_owner and t.attempt == ^task.attempt
                 ),
                 set: task_updates
               ) do
          mark_run_wake_pending!(task.run_id, lease_token)
          :ok
        else
          {0, _} -> repo().rollback({:activity_task_result_failed, :task_lease_mismatch})
        end
      end)

    case result do
      {:ok, :ok} ->
        Snapshotter.maybe_snapshot(task.instance, task.run_id, lease_token, __MODULE__)
        :ok

      {:error, reason} ->
        raise JournalError, op: :activity_task_result!, reason: reason
    end
  end

  defp terminal_attempt_outcome(%{type: type})
       when type in [:activity_failed, :compensation_failed],
       do: "discarded"

  defp terminal_attempt_outcome(_event), do: "completed"

  defp record_activity_attempt!(task, outcome, error) do
    now = DateTime.utc_now() |> DateTime.truncate(:microsecond)

    repo().insert_all(
      ActivityAttempt,
      [
        %{
          task_id: task.id,
          run_id: task.run_id,
          lineage_id: Map.get(task, :lineage_id, task.id),
          attempt: task.attempt,
          outcome: outcome,
          error: if(is_nil(error), do: nil, else: encode_term(error)),
          recorded_at: now
        }
      ],
      on_conflict: :nothing,
      conflict_target: [:task_id, :attempt]
    )

    :ok
  end

  defp maybe_commit_idempotency_result(_task, result, nil), do: result

  defp maybe_commit_idempotency_result(task, result, idempotency) do
    activity_module = activity_module_key(Keyword.fetch!(idempotency, :module))
    idempotency_key = Keyword.fetch!(idempotency, :key)
    now = db_now()

    {count, _} =
      repo().insert_all(
        ActivityResult,
        [
          %{
            activity_module: activity_module,
            idempotency_key: idempotency_key,
            run_id: task.run_id,
            task_id: task.id,
            seq: task.seq + 1,
            result: encode_term(result, :activity_result),
            completed_at: now
          }
        ],
        on_conflict: :nothing,
        conflict_target: [:activity_module, :idempotency_key]
      )

    case count do
      1 -> result
      0 -> fetch_activity_result!(activity_module, idempotency_key)
    end
  end

  defp fetch_activity_result!(activity_module, idempotency_key) do
    case repo().one(
           from(r in ActivityResult,
             where:
               r.activity_module == ^activity_module and r.idempotency_key == ^idempotency_key
           )
         ) do
      %ActivityResult{} = result ->
        decode_term(result.result)

      nil ->
        repo().rollback({:activity_result_conflict_failed, {activity_module, idempotency_key}})
    end
  end

  defp activity_module_key(module) when is_atom(module), do: Atom.to_string(module)
  defp activity_module_key(module) when is_binary(module), do: module

  defp lock_and_validate_active_run!(run_id, lease_token, namespace \\ nil) do
    query =
      from(r in Run,
        where: r.id == ^run_id,
        select: struct(r, [:namespace, :state, :lease_owner, :lease_token])
      )

    run = repo().one(for_update(query))

    case run do
      nil when not is_nil(namespace) ->
        repo().rollback(:not_found)

      %Run{namespace: current} when not is_nil(namespace) and current != namespace ->
        repo().rollback(:not_found)

      nil ->
        repo().rollback({:run_not_found, run_id})

      %Run{state: state} = run when state in ["running", "suspended"] ->
        validate_lease!(run, lease_token)

      %Run{state: state} ->
        repo().rollback({:run_not_active, state})
    end
  end

  defp lock_and_validate_activity_task!(task) do
    # Expiry is measured on the database clock — the same clock that wrote
    # lease_expires_at — so app/DB skew cannot shrink or stretch the TTL.
    result =
      case SQL.dialect(repo()) do
        :postgres ->
          repo().one(
            for_update(
              from(t in ActivityTask,
                where: t.id == ^task.id,
                select: {t, fragment("clock_timestamp()")}
              )
            )
          )

        :sqlite ->
          case repo().one(from(t in ActivityTask, where: t.id == ^task.id)) do
            nil -> nil
            db_task -> {db_task, SQL.utc_now()}
          end
      end

    case result do
      nil ->
        repo().rollback({:activity_task_not_found, task.id})

      {db_task, db_now} ->
        cond do
          db_task.run_id != task.run_id ->
            repo().rollback({:activity_task_run_mismatch, task.id})

          db_task.state != "leased" ->
            repo().rollback({:activity_task_not_leased, db_task.state})

          db_task.lease_owner != task.lease_owner ->
            repo().rollback(
              {:activity_task_lease_mismatch,
               expected: task.lease_owner, actual: db_task.lease_owner}
            )

          db_task.attempt != task.attempt ->
            repo().rollback(
              {:activity_task_attempt_mismatch, expected: task.attempt, actual: db_task.attempt}
            )

          is_nil(db_task.lease_expires_at) ->
            repo().rollback({:activity_task_lease_missing_expiry, task.id})

          DateTime.compare(db_task.lease_expires_at, db_now) == :lt ->
            repo().rollback({:activity_task_lease_expired, task.id})

          true ->
            :ok
        end
    end
  end

  defp maybe_insert_signal_timeout_timer(run_id, %{
         timeout_timer_id: timer_id,
         timeout_at: fires_at,
         seq: seq
       }) do
    changeset =
      %Timer{}
      |> Ecto.Changeset.change(%{
        id: timer_id,
        run_id: run_id,
        fires_at: fires_at,
        fired: false,
        owner_seq: seq
      })

    case repo().insert(changeset) do
      {:ok, _timer} -> notify_timer_armed_with_repo(run_id, fires_at)
      {:error, changeset} -> {:error, changeset}
    end
  end

  defp maybe_insert_signal_timeout_timer(_run_id, _event), do: :ok

  defp maybe_set_signal_timeout_wakeup(run_id, %{timeout_at: timeout_at}, lease_token) do
    case repo().update_all(
           leased_run_query(run_id, lease_token),
           set: [next_wakeup_at: timeout_at]
         ) do
      {1, _} -> :ok
      other -> other
    end
  end

  defp maybe_set_signal_timeout_wakeup(_run_id, _event, _lease_token), do: :ok

  defp notify_timer_armed_with_repo(run_id, fires_at) do
    notify("continuum_timer_armed", "#{run_id}|#{DateTime.to_iso8601(fires_at)}")
  end

  # PostgreSQL delivers notifications at commit to every listening node.
  # SQLite is single-node and has no NOTIFY: signal delivery and parent wakes
  # already wake local engines after commit, so only the timer wheel needs a
  # local message, sent once the arming transaction has committed.
  defp notify(channel, payload) do
    case SQL.dialect(repo()) do
      :postgres ->
        case repo().query("SELECT pg_notify($1, $2)", [channel, payload]) do
          {:ok, _} -> :ok
          {:error, reason} -> {:error, reason}
        end

      :sqlite ->
        notify_local(channel, payload)
    end
  end

  defp notify_local("continuum_timer_armed" = channel, payload) do
    case Process.get(:continuum_journal_instance) do
      %Instance{timer_wheel: timer_wheel} ->
        SQL.after_commit(fn -> send_local_notification(timer_wheel, channel, payload) end)

      nil ->
        :ok
    end
  end

  defp notify_local(_channel, _payload), do: :ok

  defp send_local_notification(name, channel, payload) do
    case Process.whereis(name) do
      nil -> :ok
      pid -> send(pid, {:notification, self(), nil, channel, payload})
    end

    :ok
  end

  defp signal_await_winner(run_id, await_event) do
    winner_seq = await_event.seq + 1
    await_name = await_event.name
    timeout_timer_id = Map.get(await_event, :timeout_timer_id)

    run_id
    |> event_at(winner_seq)
    |> case do
      nil ->
        :none

      %{type: :signal_received, name: name, payload: payload} = winner_event ->
        if SignalWait.matches?(await_name, name),
          do: {:ok, payload, winner_event},
          else: repo().rollback({:signal_await_failed, :winner_mismatch})

      %{type: :timer_fired, timer_id: ^timeout_timer_id} = winner_event
      when not is_nil(timeout_timer_id) ->
        {:timeout, winner_event}

      _other ->
        repo().rollback({:signal_await_failed, :winner_mismatch})
    end
  end

  defp consume_signal_or_timeout(run_id, await_event) do
    case take_pending_signal(run_id, await_event) do
      :none ->
        maybe_timeout_signal_await(run_id, await_event)

      {:ok, _, _} = result ->
        mark_signal_timeout_resolved(run_id, await_event)
        result
    end
  end

  defp take_pending_signal(run_id, await_event) do
    case pending_signal(run_id, await_event.name) do
      nil ->
        :none

      %Signal{} = signal ->
        # Resolve against the supplied atoms, never intern a database value.
        name = Enum.find(SignalWait.names(await_event.name), &(Atom.to_string(&1) == signal.name))
        deadline = Map.get(await_event, :timeout_at)

        if is_list(await_event.name) and not is_nil(deadline) and
             DateTime.compare(signal.inserted_at, deadline) != :lt do
          :none
        else
          consume_signal_row!(
            run_id,
            name,
            signal,
            Map.get(await_event, :command_id),
            await_event.seq + 1
          )
        end
    end
  end

  defp consume_signal_row!(run_id, name, %Signal{} = signal, command_id, seq) do
    payload = decode_term(signal.payload)

    winner_event =
      insert_event!(run_id, %{
        type: :signal_received,
        name: name,
        payload: payload,
        command_id: command_id,
        seq: seq
      })

    case repo().update_all(
           from(s in Signal, where: s.id == ^signal.id and s.delivered == false),
           set: [delivered: true]
         ) do
      {1, _} -> {:ok, payload, winner_event}
      {0, _} -> repo().rollback({:signal_consume_failed, :already_delivered})
    end
  end

  defp maybe_timeout_signal_await(
         run_id,
         %{timeout_timer_id: timer_id, timeout_at: timeout_at} = event
       ) do
    if DateTime.compare(db_now(), timeout_at) in [:gt, :eq] do
      winner_event = insert_timer_winner!(run_id, timer_id, event, event.seq + 1)
      mark_timer_resolved(run_id, timer_id, nil)
      {:timeout, winner_event}
    else
      :none
    end
  end

  defp maybe_timeout_signal_await(_run_id, _event), do: :none

  defp pending_signal(run_id, name) do
    names = Enum.map(SignalWait.names(name), &Atom.to_string/1)

    repo().one(
      SQL.for_update_skip_locked(
        from(s in Signal,
          where: s.run_id == ^run_id and s.name in ^names and s.delivered == false,
          order_by: [asc: s.inserted_at, asc: s.id],
          limit: 1
        ),
        repo()
      )
    )
  end

  defp mark_signal_timeout_resolved(run_id, %{timeout_timer_id: timer_id}) do
    mark_timer_resolved(run_id, timer_id, nil)
  end

  defp mark_signal_timeout_resolved(_run_id, _event), do: :ok

  # Two indexed reads on the events PK when the timer row knows which event
  # armed it, which every timer armed since the `owner_seq` migration does.
  # Timers armed before it fall back to the full-history scan.
  defp timer_winner(run_id, timer_id) do
    case repo().one(from(t in Timer, where: t.id == ^timer_id, select: t.owner_seq)) do
      nil -> timer_winner_by_scan(run_id, timer_id)
      owner_seq -> timer_winner_at(run_id, timer_id, owner_seq)
    end
  end

  defp timer_winner_at(run_id, timer_id, owner_seq) do
    case event_at(run_id, owner_seq) do
      nil ->
        :not_found

      timer_event ->
        if timer_owner?(timer_event, timer_id) do
          classify_timer_winner(
            timer_event,
            timer_id,
            owner_seq + 1,
            event_at(run_id, owner_seq + 1)
          )
        else
          :mismatch
        end
    end
  end

  defp timer_winner_by_scan(run_id, timer_id) do
    events = load_events(run_id)

    case Enum.find(events, &timer_owner?(&1, timer_id)) do
      nil ->
        :not_found

      timer_event ->
        winner_seq = timer_event.seq + 1
        winner = Enum.find(events, &(&1.seq == winner_seq))
        classify_timer_winner(timer_event, timer_id, winner_seq, winner)
    end
  end

  defp classify_timer_winner(timer_event, _timer_id, winner_seq, nil) do
    {:pending, timer_event, winner_seq}
  end

  defp classify_timer_winner(timer_event, timer_id, _winner_seq, winner_event) do
    case winner_event do
      %{type: :timer_fired, timer_id: ^timer_id} ->
        {:already_fired, winner_event}

      %{type: :signal_received} when timer_event.type == :signal_awaited ->
        {:already_resolved, winner_event}

      _other ->
        :mismatch
    end
  end

  defp timer_owner?(%{type: :timer_started, timer_id: event_timer_id}, timer_id)
       when event_timer_id == timer_id,
       do: true

  defp timer_owner?(%{type: :signal_awaited, timeout_timer_id: event_timer_id}, timer_id)
       when event_timer_id == timer_id,
       do: true

  defp timer_owner?(_event, _timer_id), do: false

  defp event_at(run_id, seq) do
    repo().one(
      from(e in Event,
        where: e.run_id == ^run_id and e.seq == ^seq
      )
    )
    |> case do
      nil -> nil
      event -> decode_event(event)
    end
  end

  defp load_events(run_id) do
    repo().all(
      from(e in Event,
        where: e.run_id == ^run_id,
        order_by: [asc: e.seq]
      )
    )
    |> Enum.map(&decode_event/1)
  end

  defp load_events_after(run_id, through_seq) do
    repo().all(
      from(e in Event,
        where: e.run_id == ^run_id and e.seq > ^through_seq,
        order_by: [asc: e.seq]
      )
    )
    |> Enum.map(&decode_event/1)
  end

  @doc false
  def latest_snapshot(run_id, repo \\ repo()) do
    # Newest *decodable* snapshot, not newest overall: in a mixed-version
    # rolling deploy a newer node may have written a format this release
    # cannot decode. Skipping it degrades to an older snapshot or full event
    # replay instead of a crash/reclaim loop.
    repo.one(
      from(s in Snapshot,
        where:
          s.run_id == ^run_id and
            s.format_version <= ^Continuum.Snapshot.format_version(),
        order_by: [desc: s.through_seq],
        limit: 1
      )
    )
    |> case do
      nil -> nil
      snapshot -> decode_snapshot_or_skip(snapshot)
    end
  end

  defp decode_snapshot_or_skip(%Snapshot{} = snapshot) do
    decode_snapshot(snapshot)
  rescue
    error ->
      Logger.warning(
        "Continuum snapshot #{snapshot.id} for run #{snapshot.run_id} is undecodable, " <>
          "falling back to event replay: #{Exception.message(error)}"
      )

      nil
  end

  defp insert_event!(run_id, event) do
    {event_type, payload} = encode_event(event)
    seq = event.seq || next_seq(run_id)

    changeset =
      %Event{}
      |> Ecto.Changeset.change(%{
        run_id: run_id,
        seq: seq,
        event_type: event_type,
        payload: payload,
        inserted_at: DateTime.utc_now()
      })

    case repo().insert(changeset) do
      {:ok, event_record} -> decode_event(event_record)
      {:error, changeset} -> repo().rollback({:event_insert_failed, changeset})
    end
  end

  defp maybe_snapshot_after_event(instance, run_id, event, lease_token) do
    if advancing_event?(Map.get(event, :type)) do
      Snapshotter.maybe_snapshot(instance, run_id, lease_token, __MODULE__)
    else
      :ok
    end
  end

  defp maybe_snapshot_after_signal_resolution(_instance, _run_id, :none, _lease_token), do: :ok

  defp maybe_snapshot_after_signal_resolution(instance, run_id, _value, lease_token) do
    Snapshotter.maybe_snapshot(instance, run_id, lease_token, __MODULE__)
  end

  defp advancing_event?(type) do
    type in [
      :side_effect,
      :activity_completed,
      :activity_failed,
      :signal_received,
      :timer_fired,
      :patched,
      :compensation_completed,
      :compensation_failed
    ]
  end

  defp mark_timer_resolved(run_id, timer_id, lease_token) do
    repo().update_all(
      from(t in Timer, where: t.run_id == ^run_id and t.id == ^timer_id),
      set: [fired: true]
    )

    run_query =
      case lease_token do
        nil -> from(r in Run, where: r.id == ^run_id)
        token -> leased_run_query(run_id, token)
      end

    repo().update_all(run_query, set: [next_wakeup_at: nil])
    :ok
  end

  # The process wake sent after a durable activity/timer transaction is only a
  # latency optimization: it can disappear with the writer process or between
  # nodes. Keep database evidence armed until the owning engine receives a wake
  # and clears it under the same fenced lease.
  defp mark_run_wake_pending!(run_id, lease_token) do
    query =
      case SQL.dialect(repo()) do
        :postgres ->
          from(r in leased_run_query(run_id, lease_token),
            update: [set: [next_wakeup_at: fragment("clock_timestamp()")]]
          )

        :sqlite ->
          now = SQL.utc_now()
          from(r in leased_run_query(run_id, lease_token), update: [set: [next_wakeup_at: ^now]])
      end

    case repo().update_all(query, []) do
      {1, _} -> :ok
      {0, _} -> repo().rollback({:run_wake_marker_failed, :lease_mismatch})
    end
  end

  @impl true
  def suspend!(%Instance{} = instance, run_id, lease_token) do
    with_repo(instance, fn -> suspend_with_repo!(run_id, lease_token) end)
  end

  defp suspend_with_repo!(run_id, lease_token) do
    cas_update_active_run(run_id, lease_token, %{state: "suspended"})
  end

  @impl true
  def complete!(%Instance{} = instance, run_id, result, lease_token) do
    parent_run_id =
      with_repo(instance, fn ->
        parent =
          run_in_transaction!(fn ->
            lock_parent_first(run_id)

            :ok =
              cas_update_active_run(run_id, lease_token, %{
                state: "completed",
                result: encode_term(result),
                completed_at: DateTime.utc_now()
              })

            set_terminal_retention!(run_id)

            maybe_wake_parent(run_id)
          end)

        Snapshotter.maybe_snapshot(instance, run_id, lease_token, __MODULE__)
        Continuum.Runtime.Engine.broadcast_run_finished(instance, run_id, :completed, result)
        parent
      end)

    wake_parent(instance, parent_run_id)
    :ok
  end

  @impl true
  def fail!(%Instance{} = instance, run_id, error, lease_token) do
    {public_error, stacktrace} = Continuum.RunFailure.split(error)

    parent_run_id =
      with_repo(instance, fn ->
        parent =
          run_in_transaction!(fn ->
            lock_parent_first(run_id)

            :ok =
              cas_update_active_run(run_id, lease_token, %{
                state: "failed",
                error: encode_term(public_error),
                error_stacktrace: encode_term(stacktrace),
                completed_at: DateTime.utc_now()
              })

            set_terminal_retention!(run_id)

            maybe_wake_parent(run_id)
          end)

        Snapshotter.maybe_snapshot(instance, run_id, lease_token, __MODULE__)
        broadcast_failed(instance, run_id, public_error)
        parent
      end)

    wake_parent(instance, parent_run_id)
    :ok
  end

  @unknown_version_backoff_ms 5_000

  @doc """
  Release a run whose version is not loaded on this node.

  Clears the lease and leaves the run `suspended` so another node that has
  the version loaded can claim it — an unknown version is a per-node fact,
  not a global one. Runs are no longer marked `stuck_unknown_version`;
  `Continuum.VersionRegistry.upsert_instance/2` recovers legacy stuck rows.

  The release also pushes `next_wakeup_at` a few seconds out: without the
  backoff the same incapable node re-claims the run on its next poll (and
  `NULLS FIRST` puts it at the head of every claim batch, starving runnable
  work). Signals, timers, and parent wakes overwrite the backoff, and any
  node — including a newly capable one — claims the run once it lapses.
  """
  def release_unknown_version!(%Instance{} = instance, run_id, lease_token) do
    backoff_until =
      SQL.add_utc(DateTime.utc_now(), @unknown_version_backoff_ms, :millisecond)

    with_repo(instance, fn ->
      :ok =
        cas_update_active_run(run_id, lease_token, %{
          state: "suspended",
          lease_owner: nil,
          lease_token: nil,
          lease_expires_at: nil,
          next_wakeup_at: backoff_until
        })
    end)
  end

  @impl true
  def get_run(%Instance{} = instance, run_id, namespace \\ nil, start_id \\ nil) do
    with_repo(instance, fn ->
      query = run_query(run_id, namespace)
      query = if start_id, do: where(query, [r], r.start_id == ^start_id), else: query

      case repo().one(query) do
        nil -> nil
        run -> decode_run(run)
      end
    end)
  end

  @doc false
  def get_run_metadata(%Instance{} = instance, run_id, namespace) do
    query =
      from(r in run_query(run_id, namespace),
        select: map(r, [:namespace, :state, :workflow, :version_hash])
      )

    with_repo(instance, fn ->
      case repo().one(query) do
        nil -> nil
        row -> %{row | state: DurableTerm.atom_from_binary!(row.state, :run_state)}
      end
    end)
  end

  defp run_query(run_id, namespace) do
    query = from(r in Run, where: r.id == ^run_id)
    if namespace, do: where(query, [r], r.namespace == ^namespace), else: query
  end

  defp decode_snapshot(%Snapshot{payload: payload}) do
    Continuum.Snapshot.decode(payload)
  end

  # A batch member cannot claim `seq + 1`: that position belongs to the next
  # member's schedule event. Batch terminals append at the tail instead, in the
  # order the workers actually finish, and replay reassociates by command id.
  defp activity_terminal_seq(%{parallel_batch?: true}), do: nil
  defp activity_terminal_seq(task), do: task.seq + 1

  defp compensation_terminal_seq(%{parallel_batch?: true}), do: nil
  defp compensation_terminal_seq(task), do: task.seq + 1

  defp cas_update_run(run_id, lease_token, updates) do
    query = leased_run_query(run_id, lease_token)

    case repo().update_all(query, set: Map.to_list(updates)) do
      {1, _} ->
        :ok

      {0, _} ->
        raise JournalError, op: :cas_update_run, reason: {:cas_failed, run_id}
    end
  end

  defp set_terminal_retention!(run_id) do
    {workflow, version_hash} =
      repo().one!(from(r in Run, where: r.id == ^run_id, select: {r.workflow, r.version_hash}))

    retention_ms =
      case Continuum.VersionRegistry.resolve(workflow, version_hash) do
        {:ok, entry} ->
          case Map.get(entry, :retention, :infinity) do
            :infinity -> nil
            milliseconds when is_integer(milliseconds) -> milliseconds
          end

        {:error, :unknown_version} ->
          nil
      end

    case SQL.dialect(repo()) do
      :postgres ->
        repo().query!(
          """
          UPDATE continuum_runs
          SET retention_until = CASE
            WHEN $2::bigint IS NULL THEN NULL
            ELSE clock_timestamp() + ($2::bigint * interval '1 millisecond')
          END
          WHERE id = $1::text::uuid
          """,
          [run_id, retention_ms]
        )

      :sqlite ->
        retention_until =
          if retention_ms, do: SQL.add_utc(SQL.utc_now(), retention_ms, :millisecond)

        repo().update_all(from(r in Run, where: r.id == ^run_id),
          set: [retention_until: retention_until]
        )
    end

    :ok
  end

  # Terminal and suspension transitions additionally require the run to still
  # be active: a late fail!/suspend! must never flip a run that already
  # reached completed/failed (e.g. a raise after complete! committed).
  defp cas_update_active_run(run_id, lease_token, updates) do
    query =
      leased_run_query(run_id, lease_token)
      |> where([r], r.state in ["running", "suspended"])

    case repo().update_all(query, set: Map.to_list(updates)) do
      {1, _} ->
        :ok

      {0, _} ->
        raise JournalError, op: :cas_update_run, reason: {:cas_failed, run_id}
    end
  end

  defp validate_lease!(%Run{lease_token: nil, lease_owner: nil}, nil), do: :ok

  defp validate_lease!(%Run{lease_token: token}, token) when not is_nil(token), do: :ok

  defp validate_lease!(%Run{} = run, lease_token) do
    repo().rollback(
      {:lease_mismatch,
       expected: lease_token,
       actual: %{lease_owner: run.lease_owner, lease_token: run.lease_token}}
    )
  end

  defp lock_and_validate_run!(run_id, lease_token) do
    run = repo().one(for_update(from(r in Run, where: r.id == ^run_id)))

    case run do
      nil -> repo().rollback({:run_not_found, run_id})
      %Run{} = run -> validate_lease!(run, lease_token)
    end
  end

  defp lock_and_load_run!(run_id, lease_token) do
    run = repo().one(for_update(from(r in Run, where: r.id == ^run_id)))

    case run do
      nil ->
        repo().rollback({:run_not_found, run_id})

      %Run{} = run ->
        :ok = validate_lease!(run, lease_token)
        run
    end
  end

  defp leased_run_query(run_id, nil) do
    from(r in Run,
      where: r.id == ^run_id and is_nil(r.lease_owner) and is_nil(r.lease_token)
    )
  end

  defp leased_run_query(run_id, lease_token) do
    from(r in Run,
      where: r.id == ^run_id and r.lease_token == ^lease_token
    )
  end

  defp next_seq(run_id) do
    case repo().one(
           from(e in Event,
             where: e.run_id == ^run_id,
             select: max(e.seq)
           )
         ) do
      nil -> 0
      seq -> seq + 1
    end
  end

  defp encode_event(%{type: type} = event) do
    payload =
      event
      |> Map.delete(:type)
      |> Map.delete(:seq)
      |> encode_term(:event)

    {Continuum.EventType.to_string!(type), payload}
  end

  @doc false
  def decode_event(%Event{event_type: event_type, payload: payload, seq: seq}) do
    decoded = decode_term(payload)
    type = Continuum.EventType.from_string!(event_type)

    decoded
    |> Map.put(:type, type)
    |> Map.put(:seq, seq)
    |> atomize_keys_by_type(type)
  end

  defp atomize_keys_by_type(map, :side_effect) do
    map
    |> maybe_atomize(:kind)
  end

  defp atomize_keys_by_type(map, :activity_completed) do
    map
    |> maybe_decode_mfa()
  end

  defp atomize_keys_by_type(map, :signal_received) do
    map
    |> maybe_atomize(:name)
  end

  defp atomize_keys_by_type(map, _type), do: map

  defp maybe_atomize(map, key) do
    case Map.get(map, key) || Map.get(map, to_string(key)) do
      nil ->
        map

      val when is_binary(val) ->
        Map.put(map, key, DurableTerm.atom_from_binary!(val, :event_payload_atom))

      _ ->
        map
    end
  end

  defp maybe_decode_mfa(map) do
    key = :mfa
    str_key = "mfa"

    case Map.get(map, key) || Map.get(map, str_key) do
      [mod, fun, args] when is_binary(mod) and is_binary(fun) and is_list(args) ->
        Map.put(
          map,
          key,
          {
            DurableTerm.module_from_binary!(mod, :activity_module),
            DurableTerm.atom_from_binary!(fun, :activity_function),
            args
          }
        )

      [mod, fun, args] when is_atom(mod) and is_atom(fun) and is_list(args) ->
        Map.put(map, key, {mod, fun, args})

      _ ->
        map
    end
  end

  defp decode_run(%Run{} = run) do
    {error, legacy_stacktrace} = run.error |> decode_term() |> Continuum.RunFailure.split()

    %{
      run_id: run.id,
      workflow: run.workflow,
      state: DurableTerm.atom_from_binary!(run.state, :run_state),
      result: decode_term(run.result),
      error: error,
      error_stacktrace: decode_term(run.error_stacktrace) || legacy_stacktrace,
      input: decode_term(run.input),
      attributes: run.attributes || %{},
      namespace: run.namespace || "default",
      version_hash: run.version_hash,
      trace_context: run.trace_context
    }
  end

  # Real database time (advances inside a transaction, unlike now()) — used
  # where a comparison needs "current time" on the same clock that wrote the
  # compared column.
  defp db_now, do: SQL.now(repo())

  defp encode_term(term, root \\ :value)

  defp encode_term(nil, root) when root in [:input, :signal, :activity_result],
    do: :erlang.term_to_binary(nil)

  defp encode_term(nil, _root), do: nil

  defp encode_term(term, root) do
    DurableTerm.validate!(term, root)
    :erlang.term_to_binary(term)
  end

  defp decode_term(nil), do: nil
  defp decode_term(binary) when is_binary(binary), do: DurableTerm.decode!(binary)
  defp decode_term(other), do: other

  defp broadcast_failed(_instance, _run_id, {_kind, _reason, stacktrace})
       when is_list(stacktrace),
       do: :ok

  defp broadcast_failed(instance, run_id, error) do
    Continuum.Runtime.Engine.broadcast_run_finished(instance, run_id, :failed, error)
  end

  defp with_repo(%Instance{} = instance, fun) do
    previous = Process.get(:continuum_repo)
    previous_instance = Process.get(:continuum_journal_instance)
    Process.put(:continuum_repo, instance.repo)
    Process.put(:continuum_journal_instance, instance)

    try do
      fun.()
    after
      restore(:continuum_repo, previous)
      restore(:continuum_journal_instance, previous_instance)
    end
  end

  defp restore(key, nil), do: Process.delete(key)
  defp restore(key, value), do: Process.put(key, value)

  defp transaction(fun), do: SQL.transaction(repo(), fun)

  # PostgreSQL fills these columns with microsecond `now()` defaults. SQLite's
  # clock functions stop at milliseconds, so rows inserted in the same
  # millisecond would tie on the timestamps that order dispatch and listings.
  defp stamp_sqlite_defaults(changeset, fields) do
    if SQL.sqlite?(repo()) do
      now = SQL.utc_now()
      Ecto.Changeset.change(changeset, Map.new(fields, &{&1, now}))
    else
      changeset
    end
  end

  defp for_update(query), do: SQL.for_update(query, repo())

  defp repo do
    Process.get(:continuum_repo) || Application.fetch_env!(:continuum, :repo)
  end
end
