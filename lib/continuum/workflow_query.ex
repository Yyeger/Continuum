defmodule Continuum.WorkflowQuery do
  @moduledoc false

  alias Continuum.{DurableTerm, Replay, VersionRegistry}
  alias Continuum.Replay.{Bounded, BoundedHistory}
  alias Continuum.Runtime.{Instance, Journal, NamespacePrecondition, SQL}

  @options ~w(instance journal namespace snapshot timeout_ms max_events max_history_bytes max_payload_bytes)a

  def run(id, name, opts)
      when is_binary(id) and is_atom(name) and not is_nil(name) and is_list(opts) do
    with {:ok, opts} <- Keyword.validate(opts, @options),
         true <- is_boolean(Keyword.get(opts, :snapshot, true)),
         {:ok, namespace} <- NamespacePrecondition.from_options(opts) do
      instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))
      journal = Keyword.get_lazy(opts, :journal, fn -> default_journal(instance) end)

      Bounded.run(opts, fn bounded ->
        answer(instance, journal, id, name, namespace, bounded)
      end)
    else
      {:error, {:invalid_namespace, _}} = error -> error
      _ -> {:error, :invalid_query_options}
    end
  rescue
    ArgumentError -> {:error, :invalid_query_options}
  end

  def run(_, _, _), do: {:error, :invalid_query}

  defp default_journal(%{repo: nil} = instance), do: Instance.journal(instance)
  defp default_journal(instance), do: Journal.for_repo(instance.repo)

  defp answer(instance, journal, id, name, namespace, opts) do
    with {:ok, module, input, snapshot, events} <- load(instance, journal, id, namespace, opts) do
      # Pass only the read-only replay options. Neither the journal nor an
      # alternative entrypoint is under the caller's control.
      module
      |> Replay.run(input, events,
        instance: instance,
        run_id: id,
        query_name: name,
        snapshot: snapshot,
        follow_journaled_entrypoint: false
      )
      |> result(opts[:limits])
    end
  rescue
    _ -> {:error, :replay_failed}
  catch
    _, _ -> {:error, :replay_failed}
  end

  defp load(instance, Journal.InMemory, id, namespace, opts) do
    case Journal.InMemory.get_run(instance, id) do
      %{namespace: ns} = run when is_nil(namespace) or ns == namespace ->
        memory_history(run, opts)

      _ ->
        {:error, :not_found}
    end
  end

  defp load(%{repo: nil}, _, _, _, _), do: {:error, :no_repo}

  defp load(instance, journal, id, namespace, opts) do
    if journal == Journal.for_repo(instance.repo) do
      read_consistently(instance.repo, fn -> load_durable(instance, id, namespace, opts) end)
    else
      {:error, :invalid_journal}
    end
  end

  # A manual retry can replace a snapshot and change the suffix, or pruning
  # can remove a run between reads. Capture one view, then release the
  # connection before invoking any workflow code.
  defp read_consistently(repo, fun) do
    cond do
      repo.in_transaction?() ->
        fun.()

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

  defp load_durable(instance, id, namespace, opts) do
    with {:ok, id} <- Ecto.UUID.cast(id),
         {:ok, run} <-
           BoundedHistory.fetch_run(instance, id, opts[:limits],
             namespace: namespace,
             result: false
           ),
         {:ok, %{entrypoint: entry}} <- VersionRegistry.resolve(run.workflow, run.version_hash),
         {:ok, {snapshot, events}} <- BoundedHistory.load(instance, id, entry, opts) do
      {:ok, entry, DurableTerm.decode!(run.input), snapshot, events}
    else
      :error -> {:error, :not_found}
      {:error, {:run_not_found, _}} -> {:error, :not_found}
      {:error, reason} when is_atom(reason) -> {:error, reason}
      _ -> {:error, :replay_failed}
    end
  end

  # In-memory runs use the supplied module directly. Refuse recompiled code
  # and derive the suffix from the same atomic read as the input and snapshot.
  defp memory_history(run, opts) do
    limits = opts[:limits]

    snapshot =
      if Keyword.get(opts, :snapshot, true) do
        run.snapshots
        |> Enum.max_by(& &1.through_seq, fn -> nil end)
        |> Replay.compatible_snapshot(run.workflow)
      end

    events =
      if snapshot, do: Enum.drop(run.events, snapshot.through_seq + 1), else: run.events

    cond do
      run.workflow.__continuum_workflow__().version_hash != run.version_hash ->
        {:error, :unknown_version}

      :erlang.external_size(run.input) > limits.payload_bytes ->
        {:error, :run_payload_too_large}

      length(events) > limits.events ->
        {:error, :history_event_limit}

      :erlang.external_size({snapshot, events}) > limits.history_bytes or
          Enum.any?(events, &(:erlang.external_size(&1) > limits.payload_bytes)) ->
        {:error, :history_byte_limit}

      true ->
        {:ok, run.workflow, run.input, snapshot, events}
    end
  end

  defp result({:ok, value}, limits) do
    cond do
      :erlang.external_size(value) > limits.payload_bytes -> {:error, :query_answer_too_large}
      DurableTerm.validate(value, :query_answer) != :ok -> {:error, :invalid_query_answer}
      true -> {:ok, value}
    end
  end

  defp result({:error, :query_not_found} = error, _), do: error

  defp result({:error, {:error, %Continuum.ReplayDriftError{}, _}}, _),
    do: {:error, :replay_drift}

  defp result(_, _), do: {:error, :replay_failed}
end
