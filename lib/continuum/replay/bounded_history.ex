defmodule Continuum.Replay.BoundedHistory do
  @moduledoc false
  import Ecto.Query

  alias Continuum.Runtime.Journal.Postgres
  alias Continuum.Runtime.SQL
  alias Continuum.Schema.{Event, Run, Snapshot}

  # A manual retry can replace a snapshot and change the suffix, or pruning
  # can remove a run between reads. Capture one view, then release the
  # connection before invoking any workflow code.
  def read_consistently(repo, fun) do
    cond do
      repo.in_transaction?() ->
        read_in_transaction(repo, fun)

      SQL.sqlite?(repo) ->
        {:ok, data} = repo.transaction(fun, mode: :deferred)
        data

      true ->
        {:ok, data} =
          repo.transaction(fn ->
            # A sandbox checkout already owns its outer transaction.
            if repo.config()[:pool] != Ecto.Adapters.SQL.Sandbox do
              repo.query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            end

            fun.()
          end)

        data
    end
  end

  # A nested Ecto transaction would reuse the caller's isolation level.
  # Never change that transaction or mix a scoped run with events read
  # after its ID was reused. SQLite pins a snapshot on the first read.
  defp read_in_transaction(repo, fun) do
    if SQL.sqlite?(repo) or stable_isolation?(repo) do
      fun.()
    else
      {:error, :insufficient_transaction_isolation}
    end
  end

  defp stable_isolation?(repo) do
    [[level]] = repo.query!("SHOW transaction_isolation").rows
    level in ["repeatable read", "serializable"]
  end

  # The CASE expressions apply size limits in the database before transferring
  # payloads to the replay process. Checking sizes after repo.get/all would
  # already have allocated an arbitrarily large history in the caller. The
  # statements are shared with SQLite, which has `octet_length` since 3.43.
  def fetch_run(instance, id, limits, opts \\ []) do
    max_bytes = limits.payload_bytes

    query =
      from(r in Run,
        where: r.id == ^id,
        select: %{
          id: r.id,
          workflow: r.workflow,
          version_hash: r.version_hash,
          namespace: r.namespace,
          state: r.state,
          input:
            fragment(
              "CASE WHEN octet_length(?) <= ? THEN ? ELSE NULL END",
              r.input,
              ^max_bytes,
              r.input
            )
        }
      )

    query =
      if namespace = opts[:namespace],
        do: where(query, [r], r.namespace == ^namespace),
        else: query

    # A small business answer must remain readable even when the workflow's
    # final return value is large. Only replay reports need the stored result.
    query =
      if Keyword.get(opts, :result, true) do
        select_merge(query, [r], %{
          result:
            fragment(
              "CASE WHEN octet_length(?) <= ? THEN ? ELSE NULL END",
              r.result,
              ^max_bytes,
              r.result
            ),
          too_large:
            fragment(
              "octet_length(?) > ? OR COALESCE(octet_length(?), 0) > ?",
              r.input,
              ^max_bytes,
              r.result,
              ^max_bytes
            )
        })
      else
        select_merge(query, [r], %{
          too_large: fragment("octet_length(?) > ?", r.input, ^max_bytes)
        })
      end

    row = instance.repo.one(query)
    # SQLite returns the comparison as 0/1 rather than a boolean.
    case row do
      nil -> {:error, {:run_not_found, id}}
      %{too_large: too_large} when too_large in [true, 1] -> {:error, :run_payload_too_large}
      row -> {:ok, row}
    end
  end

  def load(instance, id, entrypoint, opts) do
    limits = Keyword.fetch!(opts, :limits)

    with {:ok, snapshot, bytes} <- snapshot(instance, id, entrypoint, opts),
         {:ok, events} <- events(instance, id, snapshot, limits, bytes),
         :ok <- check_sequence(snapshot, events) do
      {:ok, {snapshot, events}}
    end
  end

  def check_sequence(snapshot, events) do
    start = if snapshot, do: snapshot.through_seq + 1, else: 0

    events
    |> Enum.reduce_while(start, fn
      %{seq: seq}, seq -> {:cont, seq + 1}
      _, _ -> {:halt, :gap}
    end)
    |> case do
      :gap -> {:error, :incomplete_history}
      _ -> :ok
    end
  end

  def usable_snapshot(snapshot, entrypoint, id) do
    if Continuum.Snapshot.contiguous?(snapshot) and snapshot.run_id == id,
      do: Continuum.Replay.compatible_snapshot(snapshot, entrypoint)
  end

  defp snapshot(instance, id, entrypoint, opts) do
    if Keyword.get(opts, :snapshot, true) do
      max_bytes = opts[:limits].history_bytes

      row =
        instance.repo.one(
          from(s in Snapshot,
            where: s.run_id == ^id,
            order_by: [desc: s.through_seq, desc: s.id],
            limit: 1,
            select: %{
              run_id: s.run_id,
              through_seq: s.through_seq,
              version_hash: s.version_hash,
              bytes: fragment("octet_length(?)", s.payload),
              payload:
                fragment(
                  "CASE WHEN octet_length(?) <= ? THEN ? ELSE NULL END",
                  s.payload,
                  ^max_bytes,
                  s.payload
                )
            }
          )
        )

      decode_snapshot(row, entrypoint, max_bytes)
    else
      {:ok, nil, 0}
    end
  end

  defp decode_snapshot(nil, _entrypoint, _max), do: {:ok, nil, 0}

  defp decode_snapshot(row, entrypoint, max) do
    cond do
      row.version_hash != entrypoint.__continuum_workflow__().version_hash ->
        {:ok, nil, 0}

      row.bytes > max ->
        {:error, :snapshot_too_large}

      true ->
        snapshot =
          row.payload
          |> Continuum.Snapshot.decode()
          |> usable_snapshot(entrypoint, row.run_id)

        if snapshot && snapshot.through_seq == row.through_seq,
          do: {:ok, snapshot, row.bytes},
          else: {:ok, nil, 0}
    end
  rescue
    # Keep the live journal's fallback for corrupt or unsupported envelopes.
    _ in [ArgumentError, Continuum.DurableTermError] -> {:ok, nil, 0}
  end

  defp events(instance, id, snapshot, limits, snapshot_bytes) do
    after_seq = if snapshot, do: snapshot.through_seq, else: -1

    sql = """
    WITH bounded AS (
      SELECT seq, event_type, payload, octet_length(payload) AS bytes
      FROM continuum_events
      WHERE run_id = $1#{if SQL.postgres?(instance.repo), do: "::text::uuid"} AND seq > $2
      ORDER BY seq LIMIT $3
    )
    SELECT seq, event_type,
      CASE WHEN bytes <= $4 AND sum(bytes) OVER () <= $5
        AND count(*) OVER () <= $6 THEN payload ELSE NULL END,
      bytes
    FROM bounded ORDER BY seq
    """

    params = [
      id,
      after_seq,
      limits.events + 1,
      limits.payload_bytes,
      limits.history_bytes - snapshot_bytes,
      limits.events
    ]

    with {:ok, %{rows: rows}} <- SQL.query(instance.repo, sql, params) do
      cond do
        length(rows) > limits.events ->
          {:error, :history_event_limit}

        Enum.any?(rows, fn [_, _, payload, _] -> is_nil(payload) end) ->
          {:error, :history_byte_limit}

        true ->
          {:ok,
           Enum.map(rows, fn [seq, type, payload, _] ->
             Postgres.decode_event(%Event{seq: seq, event_type: type, payload: payload})
           end)}
      end
    end
  end
end
