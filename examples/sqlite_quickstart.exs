# Run from the Continuum checkout with mix run examples/sqlite_quickstart.exs.
# Each invocation starts a new review. Earlier runs remain in the SQLite file.
defmodule Quickstart.Repo do
  use Ecto.Repo, otp_app: :continuum, adapter: Ecto.Adapters.SQLite3
end

defmodule Quickstart.Review do
  use Continuum.Workflow

  def run(order_id) do
    set_query(:order_status, :awaiting_review)
    decision = await(signal(:review))
    set_query(:order_status, decision)
    {:ok, %{order_id: order_id, decision: decision}}
  end
end

database = Path.expand("../tmp/quickstart.sqlite3", __DIR__)
File.mkdir_p!(Path.dirname(database))

{:ok, _repo} =
  Quickstart.Repo.start_link(
    database: database,
    pool_size: 2,
    custom_pragmas: [busy_timeout: 10_000],
    default_transaction_mode: :immediate,
    busy_timeout: 10_000,
    log: false
  )

# Use the shipped generator so the example tracks the current fresh schema.
# In an application keep migrations in source control and run mix ecto.migrate.
"Quickstart.Migration"
|> Mix.Tasks.Continuum.Gen.Migration.sqlite_migration_source()
|> Code.compile_string()

Ecto.Migrator.run(Quickstart.Repo, [{1, Quickstart.Migration}], :up, all: true, log: false)

# Preserve the history in quickstart files created before v0.11.
columns = Quickstart.Repo.query!("PRAGMA table_info(continuum_recurring_schedules)").rows

unless Enum.any?(columns, fn [_, name | _] -> name == "cron_expression" end) do
  "Quickstart.CalendarMigration"
  |> Mix.Tasks.Continuum.Gen.Migration.calendar_source()
  |> Code.compile_string()

  Ecto.Migrator.run(Quickstart.Repo, [{2, Quickstart.CalendarMigration}], :up,
    all: true,
    log: false
  )
end

columns = Quickstart.Repo.query!("PRAGMA table_info(continuum_runs)").rows

unless Enum.any?(columns, fn [_, name | _] -> name == "start_id" end) do
  "Quickstart.IdentityMigration"
  |> Mix.Tasks.Continuum.Gen.Migration.identity_source()
  |> Code.compile_string()

  Ecto.Migrator.run(Quickstart.Repo, [{3, Quickstart.IdentityMigration}], :up,
    all: true,
    log: false
  )
end

children =
  Continuum.children(
    name: :quickstart,
    repo: Quickstart.Repo,
    workflow_modules: [Quickstart.Review]
  )

{:ok, _} = Supervisor.start_link(children, strategy: :one_for_one)
opts = [instance: :quickstart]
{:ok, id} = Continuum.start(Quickstart.Review, "order-42", opts)
{:ok, :awaiting_review} = Continuum.query(id, :order_status, opts)
:ok = Continuum.signal(id, :review, :approved, opts)
{:ok, %{state: :completed, result: {:ok, order}}} = Continuum.await(id, 5_000, opts)
{:ok, :approved} = Continuum.query(id, :order_status, opts)
IO.inspect(order, label: "Completed #{id}")
IO.puts("History saved to #{database}")
