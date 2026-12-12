defmodule Continuum.Observer.Path do
  @moduledoc false

  def runs(base) do
    case prefix(base) do
      "" -> "/"
      path -> path
    end
  end

  def runs(base, namespace), do: runs(base) <> query(namespace)
  def schedules(base, namespace), do: prefix(base) <> "/schedules" <> query(namespace)
  def run(base, run_id), do: prefix(base) <> "/runs/" <> to_string(run_id)
  def health(base), do: prefix(base) <> "/health"

  # At the root only the index needs a slash. A second slash introduces a host.
  defp prefix(base), do: String.trim_trailing(base, "/")

  defp query(nil), do: ""
  defp query(namespace), do: "?" <> URI.encode_query(%{"namespace" => namespace})
end
