defmodule Continuum.Observer.ReplayReport do
  @moduledoc false

  def run(run_id, opts) do
    Continuum.Replay.Bounded.run(opts, &replay(run_id, &1))
  end

  defp replay(run_id, opts) do
    case Continuum.Replay.of_run(run_id, opts) do
      {:error, {_kind, %{} = _details}} = error -> error
      {:error, %{} = _error} -> {:error, :replay_failed}
      result -> result
    end
  rescue
    # Fail closed: SQL/decoding/redactor exceptions may embed raw payloads.
    _ -> {:error, :replay_failed}
  catch
    _, _ -> {:error, :replay_failed}
  end
end
