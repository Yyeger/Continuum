defmodule Continuum.Observer.ReplayReport do
  @moduledoc false

  alias Continuum.Runtime.Instance

  def run(run_id, opts) do
    instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

    if opts[:repo] in [nil, instance.repo] do
      opts = opts |> Keyword.delete(:repo) |> Keyword.put(:instance, instance)
      Continuum.Replay.Bounded.run(opts, &replay(run_id, &1))
    else
      {:error, :instance_repo_mismatch}
    end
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
