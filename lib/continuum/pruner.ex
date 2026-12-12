defmodule Continuum.Pruner do
  @moduledoc """
  Plans and executes bounded pruning of fully terminal logical run chains.

  History retention and idempotency retention are independent. The default
  `:keep` policy preserves activity results and external ingress keys after run
  history is removed. `:delete` is an explicit operator choice.
  """

  import Ecto.Query

  alias Continuum.Runtime.SQL

  alias Continuum.Schema.{
    ActivityAttempt,
    ActivityOperation,
    ActivityResult,
    ActivityTask,
    Event,
    Run,
    RunIngressKey,
    Signal,
    Snapshot,
    Timer
  }

  @terminal_states ~w(completed failed cancelled)
  @default_batch_size 100
  @max_batch_size 1_000

  @type idempotency_policy :: :keep | :delete
  @type plan :: %{
          chains: [map()],
          completed_before: DateTime.t(),
          run_ids: [binary()],
          chain_count: non_neg_integer(),
          run_count: non_neg_integer(),
          dependent_counts: map(),
          idempotency_policy: idempotency_policy()
        }

  @doc "Returns the next safe, bounded pruning plan without mutating data."
  @spec plan(keyword()) :: {:ok, plan()} | {:error, term()}
  def plan(opts) do
    with {:ok, repo} <- fetch_repo(opts),
         {:ok, batch_size} <- batch_size(opts),
         {:ok, older_than_days} <- older_than_days(opts),
         {:ok, idempotency_policy} <- idempotency_policy(opts) do
      cutoff = SQL.add_utc(SQL.now(repo), -older_than_days * 86_400, :second)
      chains = candidate_chains(repo, batch_size, cutoff)
      run_ids = Enum.flat_map(chains, & &1.run_ids)

      {:ok,
       %{
         chains: chains,
         completed_before: cutoff,
         run_ids: run_ids,
         chain_count: length(chains),
         run_count: length(run_ids),
         dependent_counts: dependent_counts(repo, run_ids),
         idempotency_policy: idempotency_policy
       }}
    end
  rescue
    error -> {:error, error}
  end

  @doc """
  Executes a previously returned plan after locking and revalidating it.

  On PostgreSQL, a nonempty plan requires `READ COMMITTED`, otherwise execution
  returns `{:error, :read_committed_required}`. With `:delete`, execution returns
  `{:error, :idempotency_conflict}` if a retained key or result cannot be
  attributed to the planned runs.
  """
  @spec execute(plan(), keyword()) :: {:ok, map()} | {:error, term()}
  def execute(plan, opts) do
    Continuum.Runtime.Context.reject_read_only!(:prune)
    do_execute(plan, opts)
  end

  defp do_execute(%{run_ids: []} = plan, _opts) do
    {:ok, Map.merge(plan, %{deleted_run_count: 0, deleted_idempotency_count: 0})}
  end

  defp do_execute(plan, opts) do
    with {:ok, repo} <- fetch_repo(opts) do
      SQL.history_transaction(repo, fn -> execute_transaction!(repo, plan) end)
    end
  rescue
    error -> {:error, error}
  end

  defp candidate_chains(repo, batch_size, cutoff) do
    case SQL.dialect(repo) do
      :postgres -> candidate_chains_postgres(repo, batch_size, cutoff)
      :sqlite -> candidate_chains_sqlite(repo, batch_size, cutoff)
    end
  end

  # A failed root can resume at a manually retried activity before it ever
  # records its child's result. Match the replay-tail checks in
  # ActivityOperations.retry/2, including dead letters and later retries.
  # After its own deadline it must release the children before it can be
  # pruned. A retry then checks for missing results under the parent lock.
  @doc false
  def protected_parents_sql(now_sql) do
    """
    SELECT p.id
    FROM continuum_runs p
    WHERE p.state NOT IN ('completed', 'failed', 'cancelled')
       OR (p.state = 'failed' AND p.parent_run_id IS NULL
         AND (p.retention_until IS NULL OR p.retention_until >= #{now_sql})
         AND EXISTS (
         SELECT 1
         FROM continuum_activity_tasks t
         JOIN continuum_events failure
           ON failure.run_id = t.run_id AND failure.seq = t.seq + 1
         WHERE t.run_id = p.id AND t.state IN ('discarded', 'dead_lettered')
           AND failure.event_type = 'activity_failed'
           AND NOT EXISTS (
             SELECT 1 FROM continuum_events e
             WHERE e.run_id = t.run_id
               AND (e.seq > failure.seq OR (e.seq = t.seq AND e.event_type = 'activity_batch_scheduled'))
           )
           AND NOT EXISTS (
             SELECT 1 FROM continuum_activity_tasks next_task
             WHERE next_task.parent_task_id = t.id
           )
       ))
    """
  end

  # `min` over 0/1 comparisons is `bool_and`: both ignore NULL inputs. Chain
  # members are ordered in Elixir rather than with an ordered aggregate.
  defp candidate_chains_sqlite(repo, batch_size, cutoff) do
    now = SQL.utc_now()

    %{rows: rows} =
      repo.query!(
        """
        WITH chain_stats AS (
          SELECT
            COALESCE(r.correlation_id, r.id) AS logical_id,
            json_group_array(json_array(r.started_at, hex(r.id))) AS members,
            json_group_array(hex(r.id)) AS run_ids,
            min(r.completed_at) AS oldest_completed_at,
            max(r.completed_at) AS newest_completed_at,
            min(r.state IN ('completed', 'failed', 'cancelled')) AS terminal,
            min(parent.id IS NULL) AS parents_safe,
            min(r.completed_at IS NOT NULL) AS completed,
            min(r.retention_until IS NOT NULL AND r.retention_until < ?1) AS expired,
            min(r.completed_at < ?2) AS older_than_cutoff
          FROM continuum_runs r
          LEFT JOIN (#{protected_parents_sql("?1")}) parent ON parent.id = r.parent_run_id
          GROUP BY COALESCE(r.correlation_id, r.id)
        )
        SELECT cs.logical_id, cs.members, cs.oldest_completed_at, cs.newest_completed_at
        FROM chain_stats cs
        WHERE cs.terminal
          AND cs.parents_safe
          AND cs.completed
          AND cs.expired
          AND cs.older_than_cutoff
          AND NOT EXISTS (
            SELECT 1
            FROM continuum_runs child
            WHERE child.parent_run_id IN (#{SQL.sqlite_ids_sql("cs.run_ids")})
          )
        ORDER BY cs.oldest_completed_at, cs.logical_id
        LIMIT ?3
        """,
        [SQL.timestamp(repo, now), SQL.timestamp(repo, cutoff), batch_size]
      )

    Enum.map(rows, fn [logical_id, members, oldest, newest] ->
      run_ids =
        members
        |> Jason.decode!()
        |> Enum.sort()
        |> Enum.map(fn [_started_at, encoded] -> Base.decode16!(encoded) end)

      %{
        logical_id: logical_id,
        run_ids: run_ids,
        oldest_completed_at: naive(oldest),
        newest_completed_at: naive(newest)
      }
    end)
  end

  # PostgreSQL returns these `timestamp` columns as naive datetimes.
  defp naive(timestamp), do: timestamp |> SQL.decode_timestamp() |> DateTime.to_naive()

  defp candidate_chains_postgres(repo, batch_size, cutoff) do
    %{rows: rows} =
      repo.query!(
        """
        WITH chain_stats AS (
          SELECT
            COALESCE(r.correlation_id, r.id) AS logical_id,
            array_agg(r.id::text ORDER BY r.started_at, r.id) AS run_ids,
            min(r.completed_at) AS oldest_completed_at,
            max(r.completed_at) AS newest_completed_at,
            bool_and(r.state = ANY($1)) AS terminal,
            bool_and(parent.id IS NULL) AS parents_safe,
            bool_and(r.completed_at IS NOT NULL) AS completed,
            bool_and(r.retention_until IS NOT NULL AND r.retention_until < now()) AS expired,
            bool_and(r.completed_at < $2::timestamp) AS older_than_cutoff
          FROM continuum_runs r
          LEFT JOIN (#{protected_parents_sql("now()")}) parent ON parent.id = r.parent_run_id
          GROUP BY COALESCE(r.correlation_id, r.id)
        )
        SELECT cs.logical_id::text, cs.run_ids, cs.oldest_completed_at, cs.newest_completed_at
        FROM chain_stats cs
        WHERE cs.terminal
          AND cs.parents_safe
          AND cs.completed
          AND cs.expired
          AND cs.older_than_cutoff
          AND NOT EXISTS (
            SELECT 1
            FROM continuum_runs child
            WHERE child.parent_run_id::text = ANY(cs.run_ids)
          )
        ORDER BY cs.oldest_completed_at, cs.logical_id
        LIMIT $3
        """,
        [@terminal_states, DateTime.to_naive(cutoff), batch_size]
      )

    Enum.map(rows, fn [logical_id, run_ids, oldest, newest] ->
      %{
        logical_id: logical_id,
        run_ids: run_ids,
        oldest_completed_at: oldest,
        newest_completed_at: newest
      }
    end)
  end

  defp execute_transaction!(repo, plan) do
    run_ids = plan.run_ids
    lock_chains!(repo, plan)

    if repo.exists?(from(r in Run, where: r.parent_run_id in ^run_ids)) do
      repo.rollback(:child_lineage_changed)
    end

    deleted_idempotency_count =
      case plan.idempotency_policy do
        :keep -> 0
        :delete -> delete_idempotency(repo, run_ids)
      end

    delete_history(repo, run_ids)

    {deleted_run_count, _} = repo.delete_all(from(r in Run, where: r.id in ^run_ids))

    Map.merge(plan, %{
      deleted_run_count: deleted_run_count,
      deleted_idempotency_count: deleted_idempotency_count
    })
  end

  # Capture the relationships before waiting for the parents. A concurrent
  # continuation can move even terminal children to a new parent while we
  # wait. Never acquire that new lock out of order: retry with a fresh plan.
  @doc false
  def lock_runs!(repo, run_ids) do
    parents =
      from(r in Run, where: r.id in ^run_ids, select: {r.id, r.parent_run_id})
      |> repo.all()
      |> Map.new()

    parent_ids = parents |> Map.values() |> Enum.reject(&is_nil/1) |> Enum.uniq()
    lock_parents!(repo, parent_ids)

    locked =
      repo.all(
        SQL.for_update(
          from(r in Run,
            where: r.id in ^run_ids,
            order_by: r.id,
            select:
              map(r, [
                :id,
                :parent_run_id,
                :correlation_id,
                :state,
                :completed_at,
                :retention_until
              ])
          ),
          repo
        )
      )

    unless length(locked) == length(run_ids) and
             Map.new(locked, &{&1.id, &1.parent_run_id}) == parents do
      repo.rollback(:plan_changed)
    end

    locked
  end

  defp lock_chains!(repo, %{completed_before: %DateTime{} = cutoff} = plan) do
    run_ids = plan.run_ids
    planned = for chain <- plan.chains, id <- chain.run_ids, into: %{}, do: {id, chain.logical_id}
    locked = lock_runs!(repo, run_ids)
    now = SQL.now(repo)
    members = Map.new(locked, &{&1.id, &1.correlation_id || &1.id})

    unless members == planned and
             Enum.all?(locked, &still_prunable?(&1, cutoff, now)) do
      repo.rollback(:plan_changed)
    end

    # A continuation locks its predecessor. Use a fresh statement after our
    # locks are granted to see any successor committed while we waited.
    roots = Enum.map(plan.chains, & &1.logical_id)

    additional =
      from(r in Run,
        where: r.id not in ^run_ids,
        where: r.correlation_id in ^roots or r.id in ^roots or r.continued_from_run_id in ^run_ids
      )

    if repo.exists?(additional), do: repo.rollback(:plan_changed)
  end

  defp lock_chains!(repo, _old_plan), do: repo.rollback(:plan_changed)

  # Lock parents first in the same order as cancellation, then recheck in
  # a fresh statement so we also see any retry that committed while waiting.
  defp lock_parents!(_repo, []), do: :ok

  defp lock_parents!(repo, parent_ids) do
    ids =
      from(p in Run, where: p.id in ^parent_ids, order_by: p.id, select: p.id)
      |> SQL.for_update(repo)
      |> repo.all()

    if ids != [] do
      {filter, now_sql, params} =
        case SQL.dialect(repo) do
          :postgres ->
            {"id = ANY($1::uuid[])", "now()", [Enum.map(ids, &Ecto.UUID.dump!/1)]}

          :sqlite ->
            {"id IN (#{SQL.sqlite_ids_sql("$1")})", "$2",
             [SQL.sqlite_json_ids(ids), SQL.timestamp(repo, SQL.utc_now())]}
        end

      sql = "SELECT 1 FROM (#{protected_parents_sql(now_sql)}) parents WHERE #{filter} LIMIT 1"
      if SQL.query!(repo, sql, params).rows != [], do: repo.rollback(:plan_changed)
    end
  end

  defp still_prunable?(run, cutoff, now) do
    run.state in @terminal_states and not is_nil(run.completed_at) and
      DateTime.before?(run.completed_at, cutoff) and not is_nil(run.retention_until) and
      DateTime.before?(run.retention_until, now)
  end

  defp dependent_counts(_repo, []), do: %{}

  defp dependent_counts(repo, run_ids) do
    %{
      events: count(repo, Event, run_ids),
      snapshots: count(repo, Snapshot, run_ids),
      timers: count(repo, Timer, run_ids),
      signals: count(repo, Signal, run_ids),
      activity_attempts: count(repo, ActivityAttempt, run_ids),
      activity_operations: count(repo, ActivityOperation, run_ids),
      activity_tasks: count(repo, ActivityTask, run_ids),
      activity_results: count(repo, ActivityResult, run_ids),
      ingress_keys: count(repo, RunIngressKey, run_ids)
    }
  end

  defp count(repo, schema, run_ids) do
    repo.aggregate(from(row in schema, where: row.run_id in ^run_ids), :count)
  end

  defp delete_history(repo, run_ids) do
    delete_all(repo, Event, run_ids)
    delete_all(repo, Snapshot, run_ids)
    delete_all(repo, Timer, run_ids)
    delete_all(repo, Signal, run_ids)
    delete_all(repo, ActivityAttempt, run_ids)
    delete_all(repo, ActivityOperation, run_ids)
    delete_all(repo, ActivityTask, run_ids)
  end

  @doc false
  def check_ingress_ownership!(repo, run_ids) do
    # Older releases could reuse an ID while a different workflow's ingress
    # key survived. Don't destroy the evidence that the key belongs elsewhere.
    if repo.exists?(Continuum.Runtime.Journal.Postgres.conflicting_ingress_keys(run_ids)),
      do: repo.rollback(:idempotency_conflict)
  end

  defp delete_idempotency(repo, run_ids) do
    check_ingress_ownership!(repo, run_ids)
    check_result_ownership!(repo, run_ids)

    {activity_results, _} =
      repo.delete_all(from(result in ActivityResult, where: result.run_id in ^run_ids))

    {ingress_keys, _} =
      repo.delete_all(from(key in RunIngressKey, where: key.run_id in ^run_ids))

    activity_results + ingress_keys
  end

  # A retained result can predate the current run even when there was no
  # ingress key. Check before deleting the task records. The result sequence
  # is the originating task's sequence plus one, including parallel batches.
  # A replacement may have read the cached value at exactly the same step.
  # For legacy results alone, also require the original timestamp evidence.
  defp check_result_ownership!(repo, run_ids) do
    results =
      from(a in ActivityResult,
        join: r in Run,
        on: r.id == a.run_id,
        left_join: t in ActivityTask,
        on: t.run_id == a.run_id and t.seq + 1 == a.seq and t.state == "completed",
        on:
          a.task_id == t.id or
            (is_nil(a.task_id) and a.completed_at > r.started_at and
               a.completed_at >= t.scheduled_at),
        on: t.result == a.result,
        where: a.run_id in ^run_ids,
        select: {a.activity_module, a.idempotency_key, t.mfa}
      )

    unless Enum.all?(repo.stream(results), &owned_result?/1),
      do: repo.rollback(:idempotency_conflict)
  end

  defp owned_result?({module, key, task}) when is_binary(task) do
    case Continuum.DurableTerm.decode(task) do
      {:ok, %{mfa: {mod, _, _}, idempotency_key: ^key}} when is_atom(mod) ->
        Atom.to_string(mod) == module

      _ ->
        false
    end
  end

  defp owned_result?(_), do: false

  defp delete_all(repo, schema, run_ids) do
    repo.delete_all(from(row in schema, where: row.run_id in ^run_ids))
    :ok
  end

  defp fetch_repo(opts) do
    case Keyword.get(opts, :repo) || Application.get_env(:continuum, :repo) do
      nil -> {:error, :repo_not_configured}
      repo -> {:ok, repo}
    end
  end

  defp batch_size(opts) do
    case Keyword.get(opts, :batch_size, @default_batch_size) do
      size when is_integer(size) and size > 0 -> {:ok, min(size, @max_batch_size)}
      value -> {:error, {:invalid_batch_size, value}}
    end
  end

  defp older_than_days(opts) do
    case Keyword.get(opts, :older_than_days, 0) do
      days when is_integer(days) and days >= 0 -> {:ok, days}
      value -> {:error, {:invalid_older_than_days, value}}
    end
  end

  defp idempotency_policy(opts) do
    case Keyword.get(opts, :idempotency_policy, :keep) do
      policy when policy in [:keep, :delete] -> {:ok, policy}
      value -> {:error, {:invalid_idempotency_policy, value}}
    end
  end
end
