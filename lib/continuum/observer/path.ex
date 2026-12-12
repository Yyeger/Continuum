defmodule Continuum.Observer.Path do
  @moduledoc false

  def runs(base), do: normalize_base(base)
  def runs(base, namespace), do: runs(base) <> query(namespace)
  def schedules(base, namespace), do: normalize_base(base) <> "/schedules" <> query(namespace)
  def run(base, run_id), do: normalize_base(base) <> "/runs/" <> to_string(run_id)
  def health(base), do: normalize_base(base) <> "/health"

  defp query(nil), do: ""
  defp query(namespace), do: "?" <> URI.encode_query(%{"namespace" => namespace})

  defp normalize_base(base) do
    case String.trim_trailing(base, "/") do
      "" -> "/"
      normalized -> normalized
    end
  end
end
