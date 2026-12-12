defmodule Continuum.Runtime.NamespacePrecondition do
  @moduledoc false

  import Ecto.Query, only: [where: 3]
  import Continuum.Runtime.Journal, only: [is_durable_journal: 1]

  alias Continuum.Runtime.{Instance, SQL}

  @spec resolve(Instance.t(), module(), binary(), keyword()) ::
          {:ok, binary()} | {:error, :not_found | {:invalid_namespace, term()}}
  def resolve(%Instance{} = instance, journal, run_id, opts) do
    resolved_run_id = resolve_chain_tip(instance, journal, run_id)

    case Keyword.fetch(opts, :namespace) do
      :error ->
        {:ok, resolved_run_id}

      {:ok, namespace} ->
        with {:ok, namespace} <- normalize(namespace),
             %{namespace: ^namespace} <- metadata(instance, journal, resolved_run_id, namespace) do
          {:ok, resolved_run_id}
        else
          nil -> {:error, :not_found}
          {:error, _reason} = error -> error
        end
    end
  end

  # Authorization and signal contract lookup must work even when this node
  # cannot decode a workflow's historical input or result.
  def metadata(instance, journal, id, namespace) when is_durable_journal(journal),
    do: journal.get_run_metadata(instance, id, namespace)

  def metadata(instance, journal, id, namespace),
    do: get_run(instance, journal, id, namespace)

  # Apply the guard on every read, including after a PubSub wake or a
  # continuation. A pruned run ID can refer to a different namespace by then.
  def get_run(instance, journal, id, nil), do: journal.get_run(instance, id)

  def get_run(instance, journal, id, namespace) when is_durable_journal(journal),
    do: journal.get_run(instance, id, namespace)

  def get_run(instance, journal, id, namespace) do
    case journal.get_run(instance, id) do
      %{namespace: ^namespace} = run -> run
      _ -> nil
    end
  end

  @doc false
  def from_options(opts) do
    case Keyword.fetch(opts, :namespace) do
      :error -> {:ok, nil}
      {:ok, namespace} -> normalize(namespace)
    end
  end

  @doc false
  def scope(query, opts) do
    case from_options(opts) do
      {:ok, nil} -> {:ok, query}
      {:ok, namespace} -> {:ok, where(query, [row], row.namespace == ^namespace)}
      {:error, _reason} = error -> error
    end
  end

  @spec normalize(term()) :: {:ok, binary()} | {:error, {:invalid_namespace, term()}}
  def normalize(namespace) when is_binary(namespace) and byte_size(namespace) > 0,
    do: {:ok, namespace}

  def normalize(namespace), do: {:error, {:invalid_namespace, namespace}}

  defp resolve_chain_tip(%Instance{repo: nil}, _journal, run_id), do: run_id

  defp resolve_chain_tip(instance, journal, run_id) when is_durable_journal(journal),
    do: journal.resolve_chain_tip(instance, SQL.normalize_id(instance.repo, run_id))

  defp resolve_chain_tip(_instance, _journal, run_id), do: run_id
end
