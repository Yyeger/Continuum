defmodule Mix.Tasks.Continuum.Install do
  @moduledoc """
  Generate a fresh migration and print the supervision and configuration steps.

      mix continuum.install --repo MyApp.Repo

  Uses the configured Continuum repo or the project's sole Ecto repo if
  `--repo` is omitted. Leaves application source and databases untouched.
  Existing migrations are preserved. For upgrades use `mix continuum.gen.migration`.
  """
  use Mix.Task

  @shortdoc "Guides a new PostgreSQL or SQLite installation"

  @impl true
  def run(args) do
    repo = Continuum.Setup.repo!(args)
    priv = Keyword.get(repo.config(), :priv, "priv/repo")
    files = Path.wildcard(Path.join([priv, "migrations", "*.exs"]))

    if Enum.any?(files, &String.contains?(File.read!(&1), "continuum_runs")) do
      Mix.shell().info("Found a Continuum migration. Skipping generation.")
    else
      Mix.Task.rerun("continuum.gen.migration", ["--repo", inspect(repo)])
    end

    Mix.shell().info("""
    Configure the default instance in config/config.exs
        config :continuum, repo: #{inspect(repo)}, journal: #{inspect(Continuum.Runtime.Journal.for_repo(repo))}

    Create the database if needed and apply migrations
        mix ecto.create -r #{inspect(repo)}
        mix ecto.migrate -r #{inspect(repo)}

    Place the runtime after the repo in your supervision tree
        children = [#{inspect(repo)}] ++ Continuum.children()

    Verify the installation with mix continuum.doctor --repo #{inspect(repo)}
    """)
  end
end
