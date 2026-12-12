defmodule Continuum.Setup do
  @moduledoc false

  alias Continuum.Runtime.{Instance, Journal, SQL}
  alias Continuum.Schema

  @schemas [
    Schema.Run,
    Schema.RunIngressKey,
    Schema.Event,
    Schema.ActivityAttempt,
    Schema.ActivityOperation,
    Schema.ActivityResult,
    Schema.ActivityTask,
    Schema.Signal,
    Schema.Timer,
    Schema.Snapshot,
    Schema.WorkflowVersion,
    Schema.Schedule,
    Schema.RecurringSchedule,
    Schema.HealthReview
  ]

  def repo!(args) do
    {opts, rest, invalid} = OptionParser.parse(args, strict: [repo: :string])
    if rest != [] or invalid != [], do: Mix.raise("Usage: --repo MyApp.Repo")
    Mix.Task.run("app.config")

    repo =
      case opts[:repo] do
        nil -> Application.get_env(:continuum, :repo) || single_repo()
        name -> Module.concat([name])
      end

    unless repo && Code.ensure_loaded?(repo) && function_exported?(repo, :__adapter__, 0) &&
             repo.__adapter__() in [Ecto.Adapters.Postgres, Ecto.Adapters.SQLite3] do
      Mix.raise("Pass --repo MyApp.Repo with a compiled PostgreSQL or SQLite3 Ecto repo")
    end

    repo
  end

  defp single_repo do
    case Application.get_env(Mix.Project.config()[:app], :ecto_repos, []) do
      [repo] -> repo
      _ -> nil
    end
  end

  def check(repo, opts \\ []) do
    required =
      for schema <- @schemas, field <- schema.__schema__(:fields) do
        {schema.__schema__(:source), Atom.to_string(schema.__schema__(:field_source, field))}
      end

    columns = MapSet.new(columns(repo), fn [table, column] -> {table, column} end)

    missing =
      required
      |> Enum.reject(&MapSet.member?(columns, &1))
      |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
      |> Enum.map(fn {table, fields} -> "Missing #{table} columns #{Enum.join(fields, ", ")}" end)

    case runtime_issues(repo, opts) ++ missing ++ lease_issues(repo, columns) do
      [] -> version_issues(repo)
      issues -> issues
    end
  end

  defp columns(repo) do
    sql =
      case SQL.dialect(repo) do
        :postgres ->
          """
          SELECT t.relname, a.attname
          FROM pg_class t JOIN pg_attribute a ON a.attrelid = t.oid
          WHERE pg_table_is_visible(t.oid) AND t.relname LIKE 'continuum_%'
            AND a.attnum > 0 AND NOT a.attisdropped
          """

        :sqlite ->
          """
          SELECT t.name, c.name
          FROM sqlite_master t JOIN pragma_table_info(t.name) c
          WHERE t.type = 'table' AND t.name LIKE 'continuum_%'
          """
      end

    repo.query!(sql).rows
  end

  # Never advance a lease sequence as a side effect of a health check.
  defp lease_issues(repo, columns) do
    case SQL.dialect(repo) do
      :postgres ->
        sql = """
        SELECT 1 FROM pg_class
        WHERE relname = 'continuum_lease_token_seq' AND relkind = 'S'
          AND pg_table_is_visible(oid) AND has_sequence_privilege(oid, 'USAGE,UPDATE')
        """

        if repo.query!(sql).rows == [[1]],
          do: [],
          else: ["Missing or inaccessible PostgreSQL sequence continuum_lease_token_seq"]

      :sqlite ->
        sql = """
        SELECT 1 FROM continuum_sequences
        WHERE name = 'lease_token' AND typeof(value) = 'integer'
          AND value BETWEEN 0 AND 9223372036854775806
        """

        if {"continuum_sequences", "name"} in columns and
             {"continuum_sequences", "value"} in columns and repo.query!(sql).rows == [[1]],
           do: [],
           else: ["Missing or invalid SQLite lease_token counter in continuum_sequences"]
    end
  end

  defp runtime_issues(repo, options) do
    config = Application.get_all_env(:continuum)

    opts =
      Keyword.take(config, [:activity_max_concurrency, :activity_executor, :workflow_modules])

    expected = Journal.for_repo(repo)

    cond do
      options[:named] ->
        Continuum.Config.validate_instance!(opts)
        []

      config[:repo] != repo or Journal.default() != expected ->
        [
          "Set config :continuum, repo: #{inspect(repo)}, journal: #{inspect(expected)} " <>
            "or use --named to check a named runtime's database"
        ]

      true ->
        # Build without registering or starting workers. This also checks the
        # optional dependencies required by the configured activity executor.
        Instance.new(opts)
        []
    end
  rescue
    error in ArgumentError -> [Exception.message(error)]
  end

  defp version_issues(repo) do
    # Inspect the host release even when its application has not started yet.
    modules = Application.spec(Mix.Project.config()[:app], :modules) || []
    workflows = Enum.filter(modules, &workflow?/1)
    configured = Application.get_env(:continuum, :workflow_modules) || []
    instance = %Instance{repo: repo, workflow_modules: Enum.uniq(workflows ++ configured)}

    case Continuum.Versions.check(instance: instance) do
      {:ok, report} ->
        for requirement <- report.requirements, requirement.status == :missing do
          "Missing workflow #{requirement.workflow} at #{inspect(requirement.version_hash)}"
        end

      {:error, _reason} ->
        ["Unable to verify pinned workflow versions"]
    end
  end

  defp workflow?(module) do
    Code.ensure_loaded?(module) and function_exported?(module, :__continuum_workflow__, 0)
  end
end
