defmodule Continuum.Observer.Scope do
  @moduledoc false

  import Ecto.Query
  alias Continuum.Runtime.{Instance, SQL}
  alias Continuum.Schema.{RecurringSchedule, Run, Schedule}

  # Both sources come from the host. A browser can select where to work but
  # cannot expand either the router's grant or the on_mount hook's grant.
  def new(session, assigns) do
    router = validate(Map.get(session, "namespaces", :all))
    host = validate(Map.get(assigns, :observer_namespaces, :all))

    %{
      instance: Map.get(session, "instance", Continuum),
      path: Map.get(session, "observer_path", "/continuum"),
      allowed: restrict(router, host),
      read_only:
        Map.get(session, "read_only", false) != false or
          Map.get(assigns, :observer_read_only, false) != false,
      operator: Map.get(assigns, :observer_operator, "observer")
    }
  end

  defp validate(:all), do: :all

  defp validate(names) when is_list(names) do
    names |> Enum.filter(&(is_binary(&1) and &1 != "")) |> Enum.uniq()
  end

  defp validate(_), do: []

  defp restrict(:all, allowed), do: allowed
  defp restrict(allowed, :all), do: allowed
  defp restrict(allowed, subset), do: Enum.filter(allowed, &(&1 in subset))

  def choices(%{allowed: :all} = scope) do
    repo = Instance.lookup(scope.instance).repo

    namespaces =
      for table <- [Run, Schedule, RecurringSchedule],
          name <- repo.all(from(r in table, distinct: true, select: r.namespace)),
          name != "default",
          do: name

    ["default" | namespaces |> Enum.uniq() |> Enum.sort()]
  end

  def choices(scope), do: scope.allowed

  def select_namespace(namespaces, requested) do
    if requested in namespaces, do: requested, else: List.first(namespaces)
  end

  def run_namespace(scope, id) do
    repo = Instance.lookup(scope.instance).repo

    case SQL.cast_run_id(repo, id) do
      {:ok, id} ->
        query = from(r in Run, where: r.id == ^id, select: r.namespace)

        query =
          if scope.allowed == :all,
            do: query,
            else: where(query, [r], r.namespace in ^scope.allowed)

        repo.one(query)

      :error ->
        nil
    end
  end
end
