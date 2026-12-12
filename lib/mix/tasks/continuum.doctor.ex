defmodule Mix.Tasks.Continuum.Doctor do
  @moduledoc """
  Checks the database columns, default runtime options and pinned workflow versions.

      mix continuum.doctor --repo MyApp.Repo
      mix continuum.doctor --named --repo MyApp.BillingRepo

  Uses the configured Continuum repo or the project's sole Ecto repo by default.
  Starts the repo if necessary, without booting host runtime workers. Returns a
  nonzero exit status for missing schema, configuration or version requirements.
  For a named runtime use `--named` to check its database and versions without
  assuming the default repo and journal. Verify the supervision tree separately
  with `mix continuum.health`.
  """
  use Mix.Task

  @shortdoc "Checks Continuum schema, runtime settings and workflow versions"

  @impl true
  def run(args) do
    named = "--named" in args
    repo = Continuum.Setup.repo!(List.delete(args, "--named"))

    case Ecto.Migrator.with_repo(repo, &Continuum.Setup.check(&1, named: named), pool_size: 1) do
      {:ok, [], _apps} ->
        if named do
          Mix.shell().info("Continuum database and version checks passed for #{inspect(repo)}")
        else
          Mix.shell().info("Continuum checks passed for #{inspect(repo)}")
        end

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
