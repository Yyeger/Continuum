defmodule Mix.Tasks.Continuum.ArchiveContinuedChains do
  @moduledoc """
  Deletes expired non-tail runs from `continue_as_new` chains.

      mix continuum.archive_continued_chains --repo MyApp.Repo --older-than 30d
      mix continuum.archive_continued_chains --repo MyApp.Repo --older-than 30d --execute

  The task previews deletions by default. It deletes a contiguous prefix of
  completed, expired non-tail cycles older than the cutoff. Child chains of
  live or unexpired retryable parents are protected. Consumed signal delivery IDs stay
  with the surviving chain, with their original payloads erased.
  """
  use Mix.Task

  import Ecto.Query

  alias Continuum.Pruner
  alias Continuum.Runtime.SQL

  alias Continuum.Schema.{
    ActivityAttempt,
    ActivityOperation,
    ActivityTask,
    Event,
    Run,
    Signal,
    Snapshot,
    Timer
  }

  @shortdoc "Deletes expired non-tail continue_as_new chain runs"

  @impl true
  def run(args) do
    {opts, _, _} =
      OptionParser.parse(args, switches: [repo: :string, older_than: :string, execute: :boolean])

    Mix.Task.run("app.start")

    repo = parse_repo(opts)
    days = parse_older_than!(opts[:older_than])
    dry_run? = not Keyword.get(opts, :execute, false)
    run_ids = candidate_run_ids(repo, days)

    Mix.shell().info("#{dry_prefix(dry_run?)} #{length(run_ids)} continued-chain runs")

    counts = dependent_counts(repo, run_ids)

    Enum.each(counts, fn {table, count} ->
      Mix.shell().info("#{dry_prefix(dry_run?)} #{table} rows: #{count}")
    end)

    unless dry_run? do
      deleted = delete_run_ids(repo, run_ids, days)
      Mix.shell().info("Deleted #{deleted} continuum_runs rows")
    end
  end

  # Follow links from the oldest surviving cycle. A retained predecessor
  # must keep every link to the tail, even when retention changes between
  # workflow versions or several cycles share the same timestamp.
  defp candidate_run_ids(repo, days) do
    {cutoff_sql, now_sql, params} =
      case SQL.dialect(repo) do
        :postgres ->
          {"now() - ($1::int * interval '1 day')", "now()", [days]}

        :sqlite ->
          now = SQL.utc_now()
          cutoff = SQL.add_utc(now, -days * 86_400, :second)
          {"$1", "$2", [SQL.timestamp(repo, cutoff), SQL.timestamp(repo, now)]}
      end

    sql = """
    WITH RECURSIVE eligible AS (
      SELECT r.id, r.continued_from_run_id
      FROM continuum_runs r
      WHERE r.state = 'completed'
        AND r.completed_at < #{cutoff_sql}
        AND r.retention_until < #{now_sql}
        AND EXISTS (
          SELECT 1 FROM continuum_runs successor
          WHERE successor.continued_from_run_id = r.id
        )
        AND NOT EXISTS (
          SELECT 1
          FROM continuum_runs member
          JOIN (#{Pruner.protected_parents_sql(now_sql)}) parent ON parent.id = member.parent_run_id
          WHERE member.correlation_id = r.correlation_id
        )
    ), prefix AS (
      SELECT e.id FROM eligible e
      WHERE NOT EXISTS (
        SELECT 1 FROM continuum_runs predecessor
        WHERE predecessor.id = e.continued_from_run_id
      )
      UNION ALL
      SELECT e.id FROM eligible e
      JOIN prefix ON prefix.id = e.continued_from_run_id
    )
    SELECT #{SQL.text_id(repo, "id")} FROM prefix ORDER BY id
    """

    %{rows: rows} = SQL.query!(repo, sql, params)
    Enum.map(rows, fn [run_id] -> run_id end)
  end

  defp dependent_counts(_repo, []), do: table_names() |> Enum.map(&{&1, 0})

  defp dependent_counts(repo, run_ids) do
    [
      {"continuum_events", count(repo, Event, run_ids)},
      {"continuum_snapshots", count(repo, Snapshot, run_ids)},
      {"continuum_timers", count(repo, Timer, run_ids)},
      {"continuum_signals", repo.aggregate(deletable_signals(run_ids), :count)},
      {"continuum_activity_attempts", count(repo, ActivityAttempt, run_ids)},
      {"continuum_activity_operations", count(repo, ActivityOperation, run_ids)},
      {"continuum_activity_tasks", count(repo, ActivityTask, run_ids)}
    ]
  end

  defp table_names do
    ~w(
      continuum_events
      continuum_snapshots
      continuum_timers
      continuum_signals
      continuum_activity_attempts
      continuum_activity_operations
      continuum_activity_tasks
    )
  end

  defp count(repo, schema, run_ids) do
    repo.aggregate(from(row in schema, where: row.run_id in ^run_ids), :count)
  end

  defp delete_run_ids(_repo, [], _days), do: 0

  defp delete_run_ids(repo, run_ids, days) do
    SQL.history_transaction(repo, fn ->
      Pruner.lock_parents!(repo, run_ids)

      from(r in Run, where: r.id in ^run_ids, order_by: r.id, select: r.id)
      |> SQL.for_update(repo)
      |> repo.all()

      eligible = MapSet.new(candidate_run_ids(repo, days))
      unless Enum.all?(run_ids, &MapSet.member?(eligible, &1)), do: repo.rollback(:plan_changed)

      Pruner.check_ingress_ownership!(repo, run_ids)
      preserve_signal_keys(repo, run_ids)
      delete_all(repo, Event, run_ids)
      delete_all(repo, Snapshot, run_ids)
      delete_all(repo, Timer, run_ids)
      repo.delete_all(deletable_signals(run_ids))
      delete_all(repo, ActivityAttempt, run_ids)
      delete_all(repo, ActivityOperation, run_ids)
      delete_all(repo, ActivityTask, run_ids)
      delete_runs(repo, run_ids)
    end)
    |> case do
      {:ok, deleted_runs} -> deleted_runs
      {:error, reason} -> Mix.raise("archive_continued_chains failed: #{inspect(reason)}")
    end
  end

  defp deletable_signals(run_ids) do
    from(s in Signal, where: s.run_id in ^run_ids and is_nil(s.delivery_id))
  end

  # The unique index on (correlation_id, name, delivery_id) is the dedup
  # record. Retain the row without ever releasing the key. Attaching it to
  # the tail also lets whole-chain pruning remove it later.
  defp preserve_signal_keys(repo, run_ids) do
    empty = :erlang.term_to_binary(nil)

    query =
      from(s in Signal,
        where: s.run_id in ^run_ids and not is_nil(s.delivery_id),
        update: [
          set: [
            run_id:
              fragment(
                """
                (SELECT tail.id FROM continuum_runs tail
                 WHERE tail.correlation_id = ?
                   AND NOT EXISTS (SELECT 1 FROM continuum_runs n
                                   WHERE n.continued_from_run_id = tail.id))
                """,
                s.correlation_id
              ),
            payload:
              fragment(
                "CASE WHEN ? THEN ? ELSE ? END",
                s.delivered,
                type(^empty, :binary),
                s.payload
              )
          ]
        ]
      )

    repo.update_all(query, [])
  end

  defp delete_all(repo, schema, run_ids) do
    {count, _} = repo.delete_all(from(row in schema, where: row.run_id in ^run_ids))
    count
  end

  defp delete_runs(repo, run_ids) do
    {count, _} = repo.delete_all(from(row in Run, where: row.id in ^run_ids))
    count
  end

  defp parse_repo(opts) do
    case opts[:repo] do
      nil ->
        Application.get_env(:continuum, :repo) ||
          Mix.raise("no repo configured. Pass --repo MyApp.Repo or set :continuum, :repo")

      repo ->
        Module.concat([repo])
    end
  end

  defp parse_older_than!(nil), do: Mix.raise("pass --older-than Nd, for example --older-than 30d")

  defp parse_older_than!(value) do
    case Integer.parse(value) do
      {days, "d"} when days > 0 -> days
      _ -> Mix.raise("--older-than must be a positive day duration like 30d")
    end
  end

  defp dry_prefix(true), do: "Would delete"
  defp dry_prefix(false), do: "Deleting"
end
