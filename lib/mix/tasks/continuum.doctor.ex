defmodule Mix.Tasks.Continuum.Doctor do
  @moduledoc """
  Checks the database columns, default runtime options and pinned workflow versions.

      mix continuum.doctor --repo MyApp.Repo

  Uses the configured Continuum repo or the project's sole Ecto repo by default.
  Starts the repo if necessary, without booting host runtime workers. Returns a
  nonzero exit status for missing schema, configuration or version requirements.
  For named runtimes, check the supervision tree separately with
  `mix continuum.health`.
  """
  use Mix.Task

  @shortdoc "Checks Continuum schema, runtime settings and workflow versions"

  @impl true
  def run(args) do
    repo = Continuum.Setup.repo!(args)

    case Ecto.Migrator.with_repo(repo, &Continuum.Setup.check/1, pool_size: 1) do
      {:ok, [], _apps} ->
        Mix.shell().info("Continuum checks passed for #{inspect(repo)}")

      {:ok, issues, _apps} ->
        Enum.each(issues, fn issue -> Mix.shell().error(issue) end)

        Mix.raise(
          "Continuum checks failed. Check migrations, configuration and workflow modules."
        )

      {:error, _reason} ->
        Mix.raise("Could not start #{inspect(repo)}. Check the database configuration.")
    end
  end
end
