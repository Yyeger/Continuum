defmodule Continuum.Runtime.SQL do
  @moduledoc false

  # Dialect seam for the durable runtime. PostgreSQL remains the reference
  # dialect; SQLite is supported for single-node deployments through
  # `ecto_sqlite3`. Everything that differs between the two lives here so the
  # journal, dispatchers, and lease code keep one control flow:
  #
  #   * SQLite has no row locks. A transaction that reads, validates, and then
  #     writes must take SQLite's single write lock up front (`BEGIN IMMEDIATE`),
  #     which serializes it against every other writer exactly as the
  #     PostgreSQL `FOR UPDATE` lock serializes it against the rows it touches.
  #   * SQLite has no clock functions with PostgreSQL's semantics. The database
  #     and the application share one host, so "database time" is the BEAM's
  #     UTC clock, encoded the way `ecto_sqlite3` stores `utc_datetime_usec`.
  #   * SQLite has no sequences. Lease tokens come from a one-row counter that
  #     is advanced inside the writer's transaction.
  #   * SQLite has no LISTEN/NOTIFY. Local wakeups are delivered after commit.

  require Ecto.Query

  @sqlite_adapter Ecto.Adapters.SQLite3
  @after_commit_key {__MODULE__, :after_commit}

  @type dialect :: :postgres | :sqlite

  @doc false
  @spec dialect(module() | nil) :: dialect()
  def dialect(nil), do: :postgres

  # Anything that is not verifiably an ecto_sqlite3 repo keeps the PostgreSQL
  # behavior Continuum has always had, including test doubles without an
  # adapter.
  def dialect(repo) when is_atom(repo) do
    if Code.ensure_loaded?(repo) and function_exported?(repo, :__adapter__, 0) and
         repo.__adapter__() == @sqlite_adapter,
       do: :sqlite,
       else: :postgres
  end

  @doc false
  @spec sqlite?(module() | nil) :: boolean()
  def sqlite?(repo), do: dialect(repo) == :sqlite

  @doc false
  @spec postgres?(module() | nil) :: boolean()
  def postgres?(repo), do: dialect(repo) == :postgres

  @doc """
  Run `fun` in a transaction that is safe for read-validate-write sequences.

  PostgreSQL transactions rely on explicit row locks. SQLite transactions start
  as `BEGIN IMMEDIATE`, so the writer lock is held before the first read.
  Callbacks registered with `after_commit/1` run once the outermost
  transaction commits and are dropped when it rolls back.
  """
  @spec transaction(module(), (-> term()) | Ecto.Multi.t(), keyword()) ::
          {:ok, term()} | {:error, term()} | {:error, Ecto.Multi.name(), term(), map()}
  def transaction(repo, fun, opts \\ []) when is_function(fun, 0) or is_struct(fun, Ecto.Multi) do
    if repo.in_transaction?() do
      repo.transaction(fun, opts)
    else
      outer_transaction(repo, fun, opts)
    end
  end

  # A snapshot writer locks its run but does not update the run row. Taking
  # that same lock only makes its newly committed snapshot visible if our next
  # statement gets a fresh read view. Check inside the actual transaction,
  # including when the caller supplied it. Do not abort a caller's transaction
  # merely because it uses a different isolation level.
  @doc false
  def history_transaction(repo, fun) do
    guarded = fn ->
      if sqlite?(repo) or repo.query!("SHOW transaction_isolation").rows == [["read committed"]] do
        {:ok, fun.()}
      else
        {:error, :read_committed_required}
      end
    end

    with {:ok, result} <- transaction(repo, guarded), do: result
  end

  defp outer_transaction(repo, fun, opts) do
    previous = Process.put(@after_commit_key, {repo, []})

    try do
      result = repo.transaction(fun, transaction_opts(repo, opts))
      {^repo, callbacks} = Process.get(@after_commit_key)
      restore_after_commit(previous)

      case result do
        {:ok, _value} -> Enum.each(Enum.reverse(callbacks), & &1.())
        {:error, _reason} -> :ok
        {:error, _operation, _reason, _changes} -> :ok
      end

      result
    rescue
      exception ->
        restore_after_commit(previous)
        reraise exception, __STACKTRACE__
    catch
      kind, reason ->
        restore_after_commit(previous)
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end

  defp transaction_opts(repo, opts) do
    if sqlite?(repo), do: Keyword.put_new(opts, :mode, :immediate), else: opts
  end

  defp restore_after_commit(nil), do: Process.delete(@after_commit_key)
  defp restore_after_commit(previous), do: Process.put(@after_commit_key, previous)

  @doc """
  Run `fun` after the enclosing `transaction/3` commits.

  Outside a `transaction/3`, `fun` runs immediately. Use this only for
  latency hints, such as local wakeups: durable evidence must already be in
  the committed rows.
  """
  @spec after_commit((-> term())) :: :ok
  def after_commit(fun) when is_function(fun, 0) do
    case Process.get(@after_commit_key) do
      nil ->
        fun.()
        :ok

      {repo, callbacks} ->
        Process.put(@after_commit_key, {repo, [fun | callbacks]})
        :ok
    end
  end

  # Plain Repo transactions have no Ecto post-commit hook. Never wake on
  # speculative writes. PostgreSQL NOTIFY and the mailbox scan cover them.
  @doc false
  def after_commit(repo, fun) do
    cond do
      not repo.in_transaction?() -> fun.()
      match?({^repo, _}, Process.get(@after_commit_key)) -> after_commit(fun)
      true -> :ok
    end
  end

  @doc """
  Apply `FOR UPDATE` on PostgreSQL. SQLite serializes writers instead.
  """
  @spec for_update(Ecto.Queryable.t(), module()) :: Ecto.Query.t()
  def for_update(query, repo) do
    query = Ecto.Queryable.to_query(query)
    if sqlite?(repo), do: query, else: Ecto.Query.lock(query, "FOR UPDATE")
  end

  @doc """
  Apply `FOR UPDATE SKIP LOCKED` on PostgreSQL. SQLite serializes writers.
  """
  @spec for_update_skip_locked(Ecto.Queryable.t(), module()) :: Ecto.Query.t()
  def for_update_skip_locked(query, repo) do
    query = Ecto.Queryable.to_query(query)
    if sqlite?(repo), do: query, else: Ecto.Query.lock(query, "FOR UPDATE SKIP LOCKED")
  end

  @doc """
  Current time on the clock that writes Continuum's timestamp columns.

  PostgreSQL reports `clock_timestamp()`. SQLite shares a host with the
  application, so its clock is the application's UTC clock.
  """
  @spec now(module()) :: DateTime.t()
  def now(repo) do
    case dialect(repo) do
      :sqlite ->
        utc_now()

      :postgres ->
        # Propagate the original connection/database error so the engine
        # can distinguish a journal outage from a workflow failure.
        %{rows: [[now]]} = repo.query!("SELECT clock_timestamp()")
        now
    end
  end

  @doc false
  @spec utc_now() :: DateTime.t()
  def utc_now, do: DateTime.utc_now() |> usec()

  # UTC arithmetic must remain available when a host timezone provider is down.
  @doc false
  def add_utc(%DateTime{time_zone: "Etc/UTC"} = at, amount, unit),
    do: DateTime.add(at, amount, unit, Calendar.UTCOnlyTimeZoneDatabase)

  @doc """
  Encode a timestamp as a raw-query parameter.

  `ecto_sqlite3` stores `utc_datetime_usec` as ISO 8601 text with six
  fractional digits and a `Z` suffix. Raw `exqlite` parameters would bind a
  `DateTime` without the suffix, which sorts before every stored value with
  the same digits, so SQLite parameters are encoded explicitly.
  """
  @spec timestamp(module(), DateTime.t() | nil) :: DateTime.t() | binary() | nil
  def timestamp(_repo, nil), do: nil

  def timestamp(repo, %DateTime{} = datetime) do
    case dialect(repo) do
      :postgres -> datetime
      :sqlite -> encode_sqlite_timestamp!(datetime)
    end
  end

  @doc false
  def encode_sqlite_timestamp!(%DateTime{} = datetime) do
    ensure_iso8601_storage!()

    datetime
    |> DateTime.shift_zone!("Etc/UTC", Calendar.UTCOnlyTimeZoneDatabase)
    |> usec()
    |> DateTime.to_iso8601()
  end

  @doc """
  Decode a timestamp returned by a raw query.
  """
  @spec decode_timestamp(term()) :: DateTime.t() | NaiveDateTime.t() | nil
  def decode_timestamp(nil), do: nil
  def decode_timestamp(%DateTime{} = datetime), do: datetime
  def decode_timestamp(%NaiveDateTime{} = datetime), do: datetime

  def decode_timestamp(value) when is_binary(value) do
    case DateTime.from_iso8601(value) do
      {:ok, datetime, _offset} ->
        datetime

      {:error, _reason} ->
        value
        |> NaiveDateTime.from_iso8601!()
        |> DateTime.from_naive!("Etc/UTC", Calendar.UTCOnlyTimeZoneDatabase)
    end
  end

  @doc """
  Run a raw statement written with PostgreSQL `$N` placeholders.

  Only for statements that are otherwise valid in both dialects. SQLite binds
  `$N` as a *named* parameter, numbered by first appearance rather than by
  `N`, so placeholders are rewritten to SQLite's explicitly numbered `?N`.
  """
  @spec query(module(), binary(), list()) :: {:ok, term()} | {:error, term()}
  def query(repo, sql, params \\ []), do: repo.query(statement(repo, sql), params)

  @doc "Like `query/3`, raising on error."
  @spec query!(module(), binary(), list()) :: term()
  def query!(repo, sql, params \\ []), do: repo.query!(statement(repo, sql), params)

  defp statement(repo, sql) do
    if sqlite?(repo), do: Regex.replace(~r/\$(\d+)/, sql, "?\\1"), else: sql
  end

  @doc """
  Select a UUID column as text: PostgreSQL returns `uuid` columns as binaries.
  """
  @spec text_id(module(), binary()) :: binary()
  def text_id(repo, column) do
    if sqlite?(repo), do: column, else: column <> "::text"
  end

  # SQLite stores IDs as case-sensitive TEXT. Older releases also accepted
  # the 16 raw bytes as the stored value. Prefer an existing exact ID even if
  # a textual spelling coexists in another namespace. Check before scoping.
  @doc false
  def cast_run_id(repo, id), do: cast_id(repo, id, Continuum.Schema.Run)

  defp cast_id(repo, id, schema) do
    with {:ok, canonical} <- Ecto.UUID.cast(id) do
      if sqlite?(repo) and (byte_size(id) == 36 or legacy_id?(repo, schema, id)),
        do: {:ok, id},
        else: {:ok, canonical}
    end
  end

  # A root can be archived while its successor or ingress reservation
  # survives. A schedule can own the address before a run even exists.
  defp legacy_id?(repo, Continuum.Schema.Run, id) do
    sql = """
    SELECT EXISTS (SELECT 1 FROM continuum_runs
                   WHERE id = ?1 OR correlation_id = ?1 OR continued_from_run_id = ?1
                         OR parent_run_id = ?1)
        OR EXISTS (SELECT 1 FROM continuum_run_ingress_keys WHERE run_id = ?1)
        OR EXISTS (SELECT 1 FROM continuum_activity_results WHERE run_id = ?1)
        OR EXISTS (SELECT 1 FROM continuum_schedules WHERE run_id = ?1)
    """

    repo.query!(sql, [id]).rows == [[1]]
  end

  defp legacy_id?(repo, schema, id),
    do: repo.exists?(Ecto.Query.from(row in schema, where: row.id == ^id))

  # Use the same ID for the registry, ingress reservations and persisted
  # rows. Leave non-UUID validation to the existing journal or adapter.
  @doc false
  def normalize_id(repo, id, schema \\ Continuum.Schema.Run) do
    case cast_id(repo, id, schema) do
      {:ok, canonical} -> canonical
      :error -> id
    end
  end

  # SQLite JSON arrays require valid UTF-8. Round-trip arbitrary stored ID
  # bytes through hex, decoding on the parameter side to keep index lookups.
  @doc false
  def sqlite_json_ids(ids), do: Jason.encode!(Enum.map(ids, &Base.encode16/1))

  @doc false
  def sqlite_ids_sql(param), do: "SELECT CAST(unhex(value) AS TEXT) FROM json_each(#{param})"

  @doc """
  Encode a run id for a raw query parameter.
  """
  @spec uuid(module(), binary()) :: binary()
  def uuid(repo, id) when is_binary(id) do
    case dialect(repo) do
      :postgres -> Ecto.UUID.dump!(id)
      :sqlite -> id
    end
  end

  @doc """
  Allocate the next fencing token.

  PostgreSQL uses `continuum_lease_token_seq`. SQLite advances the
  `continuum_sequences` counter, which must happen inside the transaction
  that stores the token so allocation and use commit together.
  """
  @spec next_lease_token!(module()) :: pos_integer()
  def next_lease_token!(repo) do
    sql =
      case dialect(repo) do
        :postgres ->
          "SELECT nextval('continuum_lease_token_seq')"

        :sqlite ->
          """
          UPDATE continuum_sequences
          SET value = value + 1
          WHERE name = 'lease_token'
          RETURNING value
          """
      end

    case repo.query!(sql, []) do
      %{rows: [[token]]} ->
        token

      %{rows: []} ->
        raise ArgumentError,
              "continuum_sequences has no lease_token row; generate the Continuum " <>
                "SQLite migration with mix continuum.gen.migration"
    end
  end

  @doc """
  True when `error` is a database driver error rather than a programming bug.
  """
  @spec database_error?(term()) :: boolean()
  def database_error?(%Postgrex.Error{}), do: true
  def database_error?(%DBConnection.ConnectionError{}), do: true
  def database_error?(error) when is_struct(error, Exqlite.Error), do: true
  def database_error?(_error), do: false

  @doc "Pad the fractional precision required by Ecto's utc_datetime_usec fields."
  @spec usec(DateTime.t()) :: DateTime.t()
  def usec(%DateTime{microsecond: {microsecond, _precision}} = datetime) do
    %{datetime | microsecond: {microsecond, 6}}
  end

  defp ensure_iso8601_storage! do
    case Application.get_env(:ecto_sqlite3, :datetime_type, :iso8601) do
      :iso8601 ->
        :ok

      other ->
        raise ArgumentError,
              "Continuum requires ecto_sqlite3's default :iso8601 datetime storage; " <>
                "got config :ecto_sqlite3, datetime_type: #{inspect(other)}"
    end
  end
end
