defmodule Mix.Tasks.Continuum.Partitions.DropOld do
  @moduledoc """
  Drops old `continuum_events` partitions whose rows all belong to expired runs.

      mix continuum.partitions.drop_old
      mix continuum.partitions.drop_old --older-than 180d --execute
      mix continuum.partitions.drop_old --repo MyApp.Repo --older-than 180d --execute

  The task is a dry run by default. Pass `--execute` to drop eligible
  partitions. `--older-than Nd` defaults to 180 days. A partition is eligible
  only when its upper bound is before that cutoff and the current UTC month,
  and every surviving run with events there is terminal with an expired
  retention deadline. Execution locks the event table and rechecks each
  eligible partition before dropping it.
  """
  use Mix.Task

  @shortdoc "Drops expired continuum_events partitions"

  @switches [repo: :string, execute: :boolean, older_than: :string]
  @default_older_than_days 180

  @impl true
  def run(args) do
    {opts, rest, invalid} = OptionParser.parse(args, strict: @switches)
    validate_args!(rest, invalid)
    Mix.Task.run("app.start")

    repo = parse_repo(opts)

    if Continuum.Runtime.SQL.sqlite?(repo) do
      Mix.raise(
        "continuum_events partitions are PostgreSQL-only; SQLite keeps a single events table"
      )
    end

    dry_run? = not Keyword.get(opts, :execute, false)
    older_than_days = parse_older_than(opts)
    now = DateTime.utc_now()
    current_month = current_month(now)

    cutoff_date =
      now |> Continuum.Runtime.SQL.add_utc(-older_than_days, :day) |> DateTime.to_date()

    expired =
      for {oid, name} <- partitions(repo),
          old_managed_partition?(name, current_month, cutoff_date),
          fully_expired?(repo, name),
          dry_run? or drop_if_expired(repo, oid, name) do
        prefix = if dry_run?, do: "Would drop ", else: "Dropped "
        Mix.shell().info(prefix <> name)
        name
      end

    :telemetry.execute([:continuum, :partition, :dropped], %{count: length(expired)}, %{
      dry_run?: dry_run?,
      older_than_days: older_than_days,
      partitions: expired
    })
  end

  # DROP requires an exclusive parent lock anyway. Take it first so a retry
  # that already read the journal commits before our final eligibility read.
  # A later retry cannot validate its tail until this transaction ends.
  # ONLY avoids recursively locking all of the other partitions.
  defp drop_if_expired(repo, oid, name) do
    Continuum.Runtime.SQL.history_transaction(repo, fn ->
      repo.query!("LOCK TABLE ONLY continuum_events IN ACCESS EXCLUSIVE MODE")
      {oid, name} in partitions(repo) and drop_locked_partition(repo, name)
    end)
    |> case do
      {:ok, dropped?} ->
        dropped?

      {:error, :read_committed_required} ->
        Mix.raise(
          "partition cleanup requires READ COMMITTED isolation for the final eligibility check"
        )

      {:error, reason} ->
        Mix.raise("partition cleanup failed: #{inspect(reason)}")
    end
  end

  defp drop_locked_partition(repo, name) do
    repo.query!("LOCK TABLE ONLY #{quote_ident(name)} IN ACCESS EXCLUSIVE MODE")

    if fully_expired?(repo, name) do
      repo.query!("DROP TABLE #{quote_ident(name)}")
      true
    else
      false
    end
  end

  defp partitions(repo) do
    %{rows: rows} =
      repo.query!("""
      SELECT c.oid, c.relname
      FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
      WHERE i.inhparent = 'continuum_events'::regclass
        AND c.relispartition AND c.relkind = 'r'
        AND pg_table_is_visible(c.oid)
      ORDER BY c.relname
      """)

    Enum.map(rows, fn [oid, name] -> {oid, name} end)
  end

  defp old_managed_partition?("continuum_events_y" <> rest, current_month, cutoff_date) do
    with <<year::binary-size(4), "_m", month::binary-size(2)>> <- rest,
         {year, ""} <- Integer.parse(year),
         {month, ""} <- Integer.parse(month),
         {:ok, month_start} <- Date.new(year, month, 1) do
      month_end = month_start |> Date.add(32) |> Date.beginning_of_month()

      Date.compare(month_end, current_month) != :gt and
        Date.compare(month_end, cutoff_date) != :gt
    else
      _ -> false
    end
  end

  defp old_managed_partition?(_partition, _current_month, _cutoff_date), do: false

  defp fully_expired?(repo, partition) do
    sql = """
    SELECT NOT EXISTS (
      SELECT 1
      FROM ONLY #{quote_ident(partition)} e
      JOIN continuum_runs r ON r.id = e.run_id
      WHERE r.state NOT IN ('completed', 'failed', 'cancelled')
         OR r.retention_until IS NULL OR r.retention_until >= now()
    )
    """

    %{rows: [[expired?]]} = repo.query!(sql)
    expired?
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

  defp parse_older_than(opts) do
    case Keyword.get(opts, :older_than, "#{@default_older_than_days}d") do
      value when is_binary(value) ->
        case Regex.run(~r/^(\d+)d$/, value, capture: :all_but_first) do
          [days] ->
            case Integer.parse(days) do
              {days, ""} when days >= 0 -> days
              _ -> invalid_older_than!(value)
            end

          _ ->
            invalid_older_than!(value)
        end

      value ->
        invalid_older_than!(value)
    end
  end

  defp invalid_older_than!(value) do
    Mix.raise(
      "--older-than must be a non-negative duration in days such as 180d, got: #{inspect(value)}"
    )
  end

  defp validate_args!(rest, invalid) do
    if invalid != [], do: Mix.raise("invalid options: #{format_invalid(invalid)}")
    if rest != [], do: Mix.raise("unexpected arguments: #{Enum.join(rest, " ")}")
  end

  defp format_invalid(invalid) do
    Enum.map_join(invalid, ", ", fn {option, value} ->
      if is_nil(value), do: to_string(option), else: "#{option}=#{value}"
    end)
  end

  defp current_month(now) do
    today = DateTime.to_date(now)
    Date.new!(today.year, today.month, 1)
  end

  defp quote_ident(name), do: ~s("#{String.replace(name, ~s("), ~s(""))}")
end
