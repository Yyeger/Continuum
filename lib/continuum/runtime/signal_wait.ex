defmodule Continuum.Runtime.SignalWait do
  @moduledoc false

  # Single waits retain their original event shape and bare payload. A list
  # marks an await_any and is persisted even for a pre-buffered winner.
  def names(names) when is_list(names), do: names
  def names(name), do: [name]

  def matches?(names, name) when is_list(names), do: name in names
  def matches?(expected, name), do: expected == name

  def result(names, name, payload) when is_list(names), do: {name, payload}
  def result(_expected, _name, payload), do: payload

  def validate_any!(names, opts, workflow) do
    unless is_list(names) and names != [] and Enum.all?(names, &is_atom/1) and
             Enum.uniq(names) == names do
      raise ArgumentError, "await_any expects a nonempty list of distinct signal atoms"
    end

    case opts do
      [] -> :ok
      [timeout: ms] when is_integer(ms) and ms >= 0 -> :ok
      _ -> raise ArgumentError, "await_any accepts only a nonnegative millisecond :timeout"
    end

    if contracts = workflow.__continuum_workflow__().signals do
      Enum.each(names, fn name ->
        unless Map.has_key?(contracts, name) do
          raise ArgumentError, "undeclared signal #{inspect(name)} in await_any"
        end
      end)
    end
  end
end
