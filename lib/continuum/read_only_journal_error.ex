defmodule Continuum.ReadOnlyJournalError do
  @moduledoc """
  Raised when read-only replay reaches a live runtime API or journal operation.

  `Continuum.Replay` and `mix continuum.replay` are structurally read-only: the
  context they build is given its history up front and carries
  `Continuum.Runtime.Journal.ReadOnly`, which implements every journal callback
  as a raise. The public `Continuum` API also rejects live operations from
  that context, including calls from previously compiled workflows.
  """

  defexception [:operation, :run_id]

  @type t :: %__MODULE__{operation: atom(), run_id: binary() | nil}

  @impl true
  def message(%__MODULE__{operation: operation, run_id: run_id}) do
    "read-only replay attempted #{operation}" <>
      run_suffix(run_id) <>
      ". Keep live runtime calls outside workflow code"
  end

  defp run_suffix(nil), do: ""
  defp run_suffix(run_id), do: " on run #{run_id}"
end
