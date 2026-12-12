defmodule Mix.Tasks.Continuum.Gen.Migration do
  @moduledoc """
  Generates the Ecto migration that creates Continuum's tables.

      mix continuum.gen.migration
      mix continuum.gen.migration --from 0.6.1
      mix continuum.gen.migration --from 0.6.4
      mix continuum.gen.migration --from 0.7.1
      mix continuum.gen.migration --from 0.7.2
      mix continuum.gen.migration --from 0.8.1
      mix continuum.gen.migration --from 0.8.5
      mix continuum.gen.migration --from 0.10.0
      mix continuum.gen.migration --from 0.11.0

  Writes a single migration file under the repo's Ecto migrations directory
  (for example `priv/billing_repo/migrations/` for `MyApp.BillingRepo`).
  The fresh migration creates `continuum_runs`,
  monthly-partitioned `continuum_events`, `continuum_signals`,
  `continuum_timers`, `continuum_activity_tasks`,
  `continuum_activity_results`, `continuum_snapshots`,
  `continuum_workflow_versions`, and the `continuum_lease_token_seq` sequence.

  When the repo uses `Ecto.Adapters.SQLite3`, the fresh migration creates the
  SQLite schema instead: a plain `continuum_events` table (SQLite has no
  partitions) and a `continuum_sequences` counter that replaces the lease-token
  sequence. The calendar scheduling upgrade accepts `--from` versions 0.9.0
  through 0.10.0 on both databases. Earlier upgrades are PostgreSQL-only.
  After the calendar upgrade, use `--from 0.11.0` for the run and result
  identity columns on either database.
  """
  use Mix.Task

  import Macro, only: [camelize: 1]

  @shortdoc "Generates a fresh or versioned Continuum migration"

  @impl true
  def run(args) do
    {opts, rest, invalid} =
      OptionParser.parse(args, strict: [repo: :string, from: :string])

    validate_args!(rest, invalid)

    repo = parse_repo(opts)
    path = source_migrations_path(repo)
    File.mkdir_p!(path)

    timestamp = timestamp()
    {name, source} = migration(dialect(repo), opts[:from], repo)
    filename = Path.join(path, "#{timestamp}_#{name}.exs")

    if File.exists?(filename) do
      Mix.raise("migration #{filename} already exists")
    end

    File.write!(filename, source)
    Mix.shell().info("Created #{filename}")
  end

  @calendar_upgrades ~w(0.9.0 0.9.1 0.9.2 0.9.3 0.9.4 0.9.5 0.9.6 0.10.0)

  defp migration(_dialect, "0.11.0", repo) do
    name = "add_continuum_run_and_result_identities"
    {name, identity_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration(dialect, version, repo)
       when version in @calendar_upgrades or (dialect == :postgres and version == "0.8.5") do
    name = "add_continuum_cron_schedules"
    {name, calendar_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration(:sqlite, nil, repo) do
    name = "create_continuum_tables"
    {name, sqlite_migration_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration(:sqlite, version, _repo) do
    Mix.raise(
      "Continuum upgrade migrations (--from #{version}) are PostgreSQL-only; " <>
        "SQLite upgrades require 0.9.x, 0.10.0 or 0.11.0"
    )
  end

  defp migration(:postgres, version, repo), do: migration(version, repo)

  defp migration(nil, repo) do
    name = "create_continuum_tables"
    {name, migration_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration("0.6.1", repo) do
    name = "upgrade_continuum_v0_6_1_to_v0_6_2"
    {name, upgrade_0_6_1_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration("0.6.4", repo) do
    name = "upgrade_continuum_v0_6_4_to_v0_7_0"
    {name, upgrade_0_6_4_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration("0.7.1", repo) do
    name = "upgrade_continuum_v0_7_1_to_v0_7_2"
    {name, upgrade_0_7_1_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration("0.7.2", repo) do
    name = "upgrade_continuum_v0_7_2_to_v0_8"
    {name, upgrade_0_7_2_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration("0.8.1", repo) do
    name = "add_continuum_recurring_schedules"
    {name, recurring_source("#{inspect(repo)}.Migrations.#{camelize(name)}")}
  end

  defp migration(version, _repo) do
    Mix.raise(
      "unsupported Continuum upgrade source #{inspect(version)}; " <>
        "supported: 0.6.1, 0.6.4, 0.7.1, 0.7.2, 0.8.1, 0.8.5, 0.9.x, 0.10.0, 0.11.0"
    )
  end

  defp validate_args!(rest, invalid) do
    if invalid != [], do: Mix.raise("invalid options: #{inspect(invalid)}")
    if rest != [], do: Mix.raise("unexpected arguments: #{Enum.join(rest, " ")}")
  end

  defp dialect(repo) do
    if Code.ensure_loaded?(repo) and function_exported?(repo, :__adapter__, 0) do
      Continuum.Runtime.SQL.dialect(repo)
    else
      :postgres
    end
  end

  defp source_migrations_path(repo) do
    Path.join(Mix.EctoSQL.source_repo_priv(repo), "migrations")
  end

  defp parse_repo(opts) do
    case opts[:repo] do
      nil ->
        Application.get_env(:continuum, :repo) ||
          Mix.raise(
            "no repo configured. Pass --repo MyApp.Repo or set " <>
              ":continuum, :repo in config"
          )

      repo_str ->
        Module.concat([repo_str])
    end
  end

  defp timestamp do
    {{y, m, d}, {hh, mm, ss}} = :calendar.universal_time()
    "#{y}#{pad(m)}#{pad(d)}#{pad(hh)}#{pad(mm)}#{pad(ss)}"
  end

  defp pad(n) when n < 10, do: "0#{n}"
  defp pad(n), do: "#{n}"

  defp migration_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      def up do
        execute "CREATE SEQUENCE IF NOT EXISTS continuum_lease_token_seq"

        create table(:continuum_runs, primary_key: false, options: "WITH (fillfactor = 70)") do
          add :id, :uuid, primary_key: true
          add :start_id, :bytea, null: false, default: fragment("uuid_send(gen_random_uuid())")
          add :workflow, :text, null: false
          add :version_hash, :bytea, null: false
          add :namespace, :text, null: false, default: "default"
          add :idempotency_key, :text
          add :state, :text, null: false
          add :input, :bytea, null: false
          add :attributes, :map, null: false, default: %{}
          add :result, :bytea
          add :error, :bytea
          add :error_stacktrace, :bytea
          add :trace_context, :bytea
          add :parent_run_id, :uuid
          add :parent_command_id, :bytea
          add :correlation_id, :uuid
          add :continued_from_run_id, :uuid
          add :started_at, :utc_datetime_usec, null: false, default: fragment("now()")
          add :completed_at, :utc_datetime_usec
          add :lease_owner, :text
          add :lease_token, :bigint
          add :lease_acquired_at, :utc_datetime_usec
          add :lease_heartbeat_at, :utc_datetime_usec
          add :lease_expires_at, :utc_datetime_usec
          add :next_wakeup_at, :utc_datetime_usec
          add :retention_until, :utc_datetime_usec
          add :cancel_requested_at, :utc_datetime_usec
        end

        execute \"\"\"
        CREATE INDEX continuum_runs_dispatch_idx
          ON continuum_runs (next_wakeup_at NULLS LAST)
          WHERE state = 'suspended' AND lease_owner IS NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_lease_idx
          ON continuum_runs (lease_expires_at)
          WHERE lease_owner IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_catch_up_idx
          ON continuum_runs (next_wakeup_at, lease_expires_at, id)
          WHERE state IN ('running', 'suspended')
            AND lease_owner IS NOT NULL
            AND lease_token IS NOT NULL
            AND next_wakeup_at IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_parent_idx
          ON continuum_runs (parent_run_id)
          WHERE parent_run_id IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_correlation_idx
          ON continuum_runs (correlation_id)
          WHERE correlation_id IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_continued_from_idx
          ON continuum_runs (continued_from_run_id)
          WHERE continued_from_run_id IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_correlation_completed_idx
          ON continuum_runs (correlation_id, completed_at)
          WHERE correlation_id IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_attributes_gin_idx
          ON continuum_runs USING gin (attributes)
        \"\"\"

        execute \"\"\"
        CREATE INDEX continuum_runs_namespace_state_idx
          ON continuum_runs (namespace, state)
        \"\"\"

        execute \"\"\"
        CREATE UNIQUE INDEX continuum_runs_ingress_key_idx
          ON continuum_runs (namespace, workflow, idempotency_key)
          WHERE idempotency_key IS NOT NULL
            AND parent_run_id IS NULL
            AND continued_from_run_id IS NULL
        \"\"\"

        create table(:continuum_run_ingress_keys, primary_key: false) do
          add :namespace, :text, null: false
          add :workflow, :text, null: false
          add :idempotency_key, :text, null: false
          add :run_id, :uuid, null: false
          add :created_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        ALTER TABLE continuum_run_ingress_keys
          ADD PRIMARY KEY (namespace, workflow, idempotency_key)
        \"\"\"

        create index(:continuum_run_ingress_keys, [:run_id])

        create table(:continuum_schedules, primary_key: false) do
          add :id, :uuid, primary_key: true
          add :run_id, :uuid, null: false
          add :workflow, :text, null: false
          add :version_hash, :bytea, null: false
          add :input, :bytea, null: false
          add :namespace, :text, null: false, default: "default"
          add :attributes, :map, null: false, default: %{}
          add :trace_context, :bytea
          add :scheduled_at, :utc_datetime_usec, null: false
          add :state, :text, null: false, default: "scheduled"
          add :attempt, :integer, null: false, default: 0
          add :claimed_at, :utc_datetime_usec
          add :started_at, :utc_datetime_usec
          add :last_error, :text
          add :inserted_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        CREATE INDEX continuum_schedules_due_idx
          ON continuum_schedules (scheduled_at, id)
          WHERE state IN ('scheduled', 'starting')
        \"\"\"

        #{recurring_up_source()}

        execute \"\"\"
        CREATE TABLE continuum_events (
          run_id uuid NOT NULL,
          seq bigint NOT NULL,
          event_type text NOT NULL,
          payload bytea NOT NULL,
          inserted_at timestamptz NOT NULL DEFAULT now(),
          PRIMARY KEY (run_id, seq, inserted_at)
        ) PARTITION BY RANGE (inserted_at)
        \"\"\"

        create_initial_event_partitions()
        create_default_event_partition()

        create table(:continuum_signals) do
          add :run_id, :uuid, null: false
          add :correlation_id, :uuid
          add :name, :text, null: false
          add :delivery_id, :text
          add :payload, :bytea, null: false
          add :delivered, :boolean, null: false, default: false
          add :inserted_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        CREATE INDEX continuum_signals_pending_idx
          ON continuum_signals (run_id, name)
          WHERE delivered = false
        \"\"\"

        execute \"\"\"
        CREATE UNIQUE INDEX continuum_signals_delivery_key_idx
          ON continuum_signals (correlation_id, name, delivery_id)
          WHERE delivery_id IS NOT NULL
        \"\"\"

        create table(:continuum_timers, primary_key: false) do
          add :id, :uuid, primary_key: true
          add :run_id, :uuid, null: false
          add :fires_at, :utc_datetime_usec, null: false
          add :fired, :boolean, null: false, default: false
          add :owner_seq, :bigint
        end

        execute \"\"\"
        CREATE INDEX continuum_timers_due_idx
          ON continuum_timers (fires_at)
          WHERE fired = false
        \"\"\"

        create table(:continuum_activity_tasks, primary_key: false) do
          add :id, :uuid, primary_key: true
          add :run_id, :uuid, null: false
          add :lineage_id, :uuid
          add :parent_task_id,
              references(:continuum_activity_tasks, type: :uuid, on_delete: :nilify_all)
          add :seq, :bigint, null: false
          add :queue, :text, null: false, default: "default"
          add :priority, :integer, null: false, default: 0
          add :mfa, :bytea, null: false
          add :attempt, :integer, null: false, default: 1
          add :state, :text, null: false
          add :scheduled_at, :utc_datetime_usec, null: false, default: fragment("now()")
          add :available_at, :utc_datetime_usec, null: false, default: fragment("now()")
          add :lease_owner, :text
          add :lease_expires_at, :utc_datetime_usec
          add :last_heartbeat_at, :utc_datetime_usec
          add :heartbeat_details, :bytea
          add :result, :bytea
          add :error, :bytea
        end

        execute \"\"\"
        CREATE INDEX continuum_activity_tasks_pickup_idx
          ON continuum_activity_tasks (queue, priority DESC, available_at, scheduled_at)
          WHERE state = 'available'
        \"\"\"

        create index(:continuum_activity_tasks, [:lineage_id, :scheduled_at])

        create table(:continuum_activity_attempts) do
          add :task_id, :uuid, null: false
          add :run_id, :uuid, null: false
          add :lineage_id, :uuid, null: false
          add :attempt, :integer, null: false
          add :outcome, :text, null: false
          add :error, :bytea
          add :recorded_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        create unique_index(:continuum_activity_attempts, [:task_id, :attempt])
        create index(:continuum_activity_attempts, [:lineage_id, :recorded_at])

        create table(:continuum_activity_operations, primary_key: false) do
          add :id, :uuid, primary_key: true
          add :task_id, :uuid, null: false
          add :successor_task_id, :uuid
          add :run_id, :uuid, null: false
          add :lineage_id, :uuid, null: false
          add :action, :text, null: false
          add :classification, :text
          add :operator, :text, null: false
          add :reason, :text, null: false
          add :retry_policy, :bytea
          add :inserted_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        create index(:continuum_activity_operations, [:lineage_id, :inserted_at])
        create unique_index(:continuum_activity_operations, [:successor_task_id])

        create table(:continuum_activity_results, primary_key: false) do
          add :activity_module, :text, null: false
          add :idempotency_key, :text, null: false
          add :run_id, :uuid, null: false
          add :task_id, :uuid
          add :seq, :bigint, null: false
          add :result, :bytea, null: false
          add :completed_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        ALTER TABLE continuum_activity_results
          ADD PRIMARY KEY (activity_module, idempotency_key)
        \"\"\"

        create index(:continuum_activity_results, [:run_id])

        create table(:continuum_snapshots) do
          add :run_id, :uuid, null: false
          add :through_seq, :bigint, null: false
          add :version_hash, :bytea, null: false
          add :format_version, :smallint, null: false, default: 1
          add :payload, :bytea, null: false
          add :taken_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        create unique_index(:continuum_snapshots, [:run_id, :through_seq],
                 name: :continuum_snapshots_run_seq_idx
               )

        execute \"\"\"
        CREATE INDEX continuum_snapshots_latest_idx
          ON continuum_snapshots (run_id, through_seq DESC)
        \"\"\"

        create table(:continuum_workflow_versions, primary_key: false) do
          add :workflow, :text, null: false
          add :version_hash, :bytea, null: false
          add :entrypoint, :text, null: false
          add :registered_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        ALTER TABLE continuum_workflow_versions
          ADD PRIMARY KEY (workflow, version_hash)
        \"\"\"

        create table(:continuum_health_reviews, primary_key: false) do
          add :finding_type, :text, null: false
          add :subject_id, :text, null: false
          add :fingerprint, :text, null: false
          add :reviewed_by, :text
          add :reason, :text
          add :reviewed_at, :utc_datetime_usec, null: false, default: fragment(\"now()\")
        end

        execute \"\"\"
        ALTER TABLE continuum_health_reviews
          ADD PRIMARY KEY (finding_type, subject_id, fingerprint)
        \"\"\"
      end

      def down do
        drop_if_exists table(:continuum_health_reviews)
        drop_if_exists table(:continuum_workflow_versions)
        drop_if_exists table(:continuum_snapshots)
        drop_if_exists table(:continuum_activity_results)
        drop_if_exists table(:continuum_activity_operations)
        drop_if_exists table(:continuum_activity_attempts)
        drop_if_exists table(:continuum_activity_tasks)
        drop_if_exists table(:continuum_timers)
        drop_if_exists table(:continuum_signals)
        drop_if_exists table(:continuum_events)
        #{recurring_down_source()}
        drop_if_exists table(:continuum_schedules)
        drop_if_exists table(:continuum_run_ingress_keys)
        drop_if_exists table(:continuum_runs)
        execute "DROP SEQUENCE IF EXISTS continuum_lease_token_seq"
      end

      defp create_initial_event_partitions do
        today = Date.utc_today()
        month = Date.new!(today.year, today.month, 1)

        for offset <- 0..3 do
          create_event_partition(Date.add(month, offset * 32) |> Date.beginning_of_month())
        end
      end

      defp create_event_partition(month) do
        next_month = month |> Date.add(32) |> Date.beginning_of_month()

        execute \"\"\"
        CREATE TABLE IF NOT EXISTS \#{event_partition_name(month)}
        PARTITION OF continuum_events
        FOR VALUES FROM ('\#{Date.to_iso8601(month)} 00:00:00+00')
        TO ('\#{Date.to_iso8601(next_month)} 00:00:00+00')
        \"\"\"
      end

      defp create_default_event_partition do
        execute \"\"\"
        CREATE TABLE IF NOT EXISTS continuum_events_default
        PARTITION OF continuum_events DEFAULT
        \"\"\"
      end

      defp event_partition_name(%Date{year: year, month: month}) do
        "continuum_events_y\#{year}_m\#{pad2(month)}"
      end

      defp pad2(month) when month < 10, do: "0\#{month}"
      defp pad2(month), do: "\#{month}"
    end
    """
  end

  defp upgrade_0_6_1_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      def up do
        alter table(:continuum_runs) do
          add_if_not_exists :cancel_requested_at, :utc_datetime_usec
          add_if_not_exists :error_stacktrace, :bytea
          add_if_not_exists :lease_acquired_at, :utc_datetime_usec
          add_if_not_exists :lease_heartbeat_at, :utc_datetime_usec
        end

        execute \"\"\"
        UPDATE continuum_runs
        SET lease_acquired_at = COALESCE(lease_acquired_at, started_at),
            lease_heartbeat_at = COALESCE(
              lease_heartbeat_at,
              lease_expires_at - interval '30 seconds'
            )
        WHERE lease_owner IS NOT NULL
        \"\"\"

        execute \"\"\"
        CREATE INDEX IF NOT EXISTS continuum_runs_catch_up_idx
          ON continuum_runs (next_wakeup_at, lease_expires_at, id)
          WHERE state IN ('running', 'suspended')
            AND lease_owner IS NOT NULL
            AND lease_token IS NOT NULL
            AND next_wakeup_at IS NOT NULL
        \"\"\"

        create_if_not_exists table(:continuum_health_reviews, primary_key: false) do
          add :finding_type, :text, null: false
          add :subject_id, :text, null: false
          add :fingerprint, :text, null: false
          add :reviewed_by, :text
          add :reason, :text
          add :reviewed_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        DO $$
        BEGIN
          IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'continuum_health_reviews_pkey'
          ) THEN
            ALTER TABLE continuum_health_reviews
              ADD PRIMARY KEY (finding_type, subject_id, fingerprint);
          END IF;
        END
        $$
        \"\"\"

        execute \"\"\"
        CREATE TABLE IF NOT EXISTS continuum_events_default
        PARTITION OF continuum_events DEFAULT
        \"\"\"

        alter table(:continuum_activity_tasks) do
          add_if_not_exists :lineage_id, :uuid
          add_if_not_exists :parent_task_id,
                            references(:continuum_activity_tasks,
                              type: :uuid,
                              on_delete: :nilify_all
                            )
        end

        execute "UPDATE continuum_activity_tasks SET lineage_id = id WHERE lineage_id IS NULL"
        create_if_not_exists index(:continuum_activity_tasks, [:lineage_id, :scheduled_at])

        create_if_not_exists table(:continuum_activity_attempts) do
          add :task_id, :uuid, null: false
          add :run_id, :uuid, null: false
          add :lineage_id, :uuid, null: false
          add :attempt, :integer, null: false
          add :outcome, :text, null: false
          add :error, :bytea
          add :recorded_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        create_if_not_exists unique_index(:continuum_activity_attempts, [:task_id, :attempt])
        create_if_not_exists index(:continuum_activity_attempts, [:lineage_id, :recorded_at])

        create_if_not_exists table(:continuum_activity_operations, primary_key: false) do
          add :id, :uuid, primary_key: true
          add :task_id, :uuid, null: false
          add :successor_task_id, :uuid
          add :run_id, :uuid, null: false
          add :lineage_id, :uuid, null: false
          add :action, :text, null: false
          add :classification, :text
          add :operator, :text, null: false
          add :reason, :text, null: false
          add :retry_policy, :bytea
          add :inserted_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        create_if_not_exists index(:continuum_activity_operations, [:lineage_id, :inserted_at])
        create_if_not_exists unique_index(:continuum_activity_operations, [:successor_task_id])
      end

      def down do
        drop_if_exists table(:continuum_activity_operations)
        drop_if_exists table(:continuum_activity_attempts)

        alter table(:continuum_activity_tasks) do
          remove_if_exists :parent_task_id, :uuid
          remove_if_exists :lineage_id, :uuid
        end

        execute "DROP TABLE IF EXISTS continuum_events_default"
        drop_if_exists table(:continuum_health_reviews)
        execute "DROP INDEX IF EXISTS continuum_runs_catch_up_idx"

        alter table(:continuum_runs) do
          remove_if_exists :lease_heartbeat_at, :utc_datetime_usec
          remove_if_exists :lease_acquired_at, :utc_datetime_usec
          remove_if_exists :error_stacktrace, :bytea
          remove_if_exists :cancel_requested_at, :utc_datetime_usec
        end
      end
    end
    """
  end

  defp upgrade_0_7_2_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      # The seq of the event that armed the timer — the `timer_started`, or the
      # `signal_awaited` for a signal timeout. Without it, firing a timer had to
      # load and decode the run's entire event history to find the owning event,
      # inside the `FOR UPDATE` transaction: quadratic on exactly the workload
      # timers exist for, a `timer(days(30))` in a loop.
      #
      # Nullable on purpose. Timers armed before this migration keep the old
      # full-history lookup, so no backfill is required and no in-flight timer
      # is disturbed.
      def up do
        alter table(:continuum_timers) do
          add(:owner_seq, :bigint)
        end
      end

      def down do
        alter table(:continuum_timers) do
          remove(:owner_seq)
        end
      end
    end
    """
  end

  defp upgrade_0_7_1_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      # Runs cancelled before v0.5.2 were stored as `failed` with an encoded
      # `:cancelled` error payload, so every read path had to recognise that
      # shape by comparing encoded bytes in SQL. Promote those rows to the
      # canonical terminal state, which makes the state column authoritative on
      # its own and keeps the classification correct once payload encoding is
      # no longer `:erlang.term_to_binary/1`.
      def up do
        execute(fn ->
          repo().query!(
            \"\"\"
            UPDATE continuum_runs
            SET state = 'cancelled'
            WHERE state = 'failed' AND error = $1
            \"\"\",
            [:erlang.term_to_binary(:cancelled)]
          )
        end)
      end

      def down do
        execute(fn ->
          repo().query!(
            \"\"\"
            UPDATE continuum_runs
            SET state = 'failed'
            WHERE state = 'cancelled' AND error = $1
            \"\"\",
            [:erlang.term_to_binary(:cancelled)]
          )
        end)
      end
    end
    """
  end

  defp upgrade_0_6_4_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      @disable_ddl_transaction true
      @disable_migration_lock true

      def up do
        alter table(:continuum_runs) do
          add :idempotency_key, :text
        end

        execute \"\"\"
        CREATE UNIQUE INDEX continuum_runs_ingress_key_idx
          ON continuum_runs (namespace, workflow, idempotency_key)
          WHERE idempotency_key IS NOT NULL
            AND parent_run_id IS NULL
            AND continued_from_run_id IS NULL
        \"\"\"

        alter table(:continuum_signals) do
          add :correlation_id, :uuid
          add :delivery_id, :text
        end

        execute \"\"\"
        UPDATE continuum_signals AS signal
        SET correlation_id = COALESCE(run.correlation_id, run.id)
        FROM continuum_runs AS run
        WHERE signal.run_id = run.id
          AND signal.correlation_id IS NULL
        \"\"\"

        execute \"\"\"
        CREATE UNIQUE INDEX continuum_signals_delivery_key_idx
          ON continuum_signals (correlation_id, name, delivery_id)
          WHERE delivery_id IS NOT NULL
        \"\"\"

        create table(:continuum_run_ingress_keys, primary_key: false) do
          add :namespace, :text, null: false
          add :workflow, :text, null: false
          add :idempotency_key, :text, null: false
          add :run_id, :uuid, null: false
          add :created_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        ALTER TABLE continuum_run_ingress_keys
          ADD PRIMARY KEY (namespace, workflow, idempotency_key)
        \"\"\"

        create index(:continuum_run_ingress_keys, [:run_id])

        execute \"\"\"
        INSERT INTO continuum_run_ingress_keys
          (namespace, workflow, idempotency_key, run_id, created_at)
        SELECT namespace, workflow, idempotency_key, id, started_at
        FROM continuum_runs
        WHERE idempotency_key IS NOT NULL
        ON CONFLICT DO NOTHING
        \"\"\"

        alter table(:continuum_activity_tasks) do
          add :last_heartbeat_at, :utc_datetime_usec
          add :heartbeat_details, :bytea
        end

        create table(:continuum_schedules, primary_key: false) do
          add :id, :uuid, primary_key: true
          add :run_id, :uuid, null: false
          add :workflow, :text, null: false
          add :version_hash, :bytea, null: false
          add :input, :bytea, null: false
          add :namespace, :text, null: false, default: "default"
          add :attributes, :map, null: false, default: %{}
          add :trace_context, :bytea
          add :scheduled_at, :utc_datetime_usec, null: false
          add :state, :text, null: false, default: "scheduled"
          add :attempt, :integer, null: false, default: 0
          add :claimed_at, :utc_datetime_usec
          add :started_at, :utc_datetime_usec
          add :last_error, :text
          add :inserted_at, :utc_datetime_usec, null: false, default: fragment("now()")
        end

        execute \"\"\"
        CREATE INDEX continuum_schedules_due_idx
          ON continuum_schedules (scheduled_at, id)
          WHERE state IN ('scheduled', 'starting')
        \"\"\"

        alter table(:continuum_activity_tasks) do
          add :queue, :text, null: false, default: "default"
          add :priority, :integer, null: false, default: 0
        end

        execute "DROP INDEX CONCURRENTLY IF EXISTS continuum_activity_tasks_pickup_idx"

        execute \"\"\"
        CREATE INDEX CONCURRENTLY continuum_activity_tasks_pickup_idx
          ON continuum_activity_tasks (queue, priority DESC, available_at, scheduled_at)
          WHERE state = 'available'
        \"\"\"
      end

      def down do
        execute "DROP INDEX CONCURRENTLY IF EXISTS continuum_activity_tasks_pickup_idx"

        execute \"\"\"
        CREATE INDEX CONCURRENTLY continuum_activity_tasks_pickup_idx
          ON continuum_activity_tasks (available_at)
          WHERE state = 'available'
        \"\"\"

        alter table(:continuum_activity_tasks) do
          remove :priority
          remove :queue
        end

        drop_if_exists table(:continuum_schedules)

        alter table(:continuum_activity_tasks) do
          remove :heartbeat_details
          remove :last_heartbeat_at
        end

        drop_if_exists table(:continuum_run_ingress_keys)
        execute "DROP INDEX IF EXISTS continuum_signals_delivery_key_idx"

        alter table(:continuum_signals) do
          remove :delivery_id
          remove :correlation_id
        end

        execute "DROP INDEX IF EXISTS continuum_runs_ingress_key_idx"

        alter table(:continuum_runs) do
          remove :idempotency_key
        end
      end
    end
    """
  end

  @doc false
  def child_handoffs_sql do
    """
    WITH RECURSIVE lineage AS (
      SELECT r.id, r.continued_from_run_id, r.correlation_id, r.namespace, r.id AS tip
      FROM continuum_runs r
      WHERE r.continued_from_run_id IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM continuum_runs n WHERE n.continued_from_run_id = r.id
        )
      UNION
      SELECT p.id, p.continued_from_run_id, p.correlation_id, p.namespace, n.tip
      FROM continuum_runs p
      JOIN lineage n ON p.id = n.continued_from_run_id
        AND p.correlation_id = n.correlation_id AND p.namespace = n.namespace
      WHERE p.state = 'completed'
    ), owners AS (
      SELECT id, namespace, tip, count(*) OVER (PARTITION BY id) AS tip_count
      FROM lineage WHERE id <> tip
    )
    UPDATE continuum_runs AS child SET parent_run_id = owners.tip
    FROM owners
    WHERE child.parent_run_id = owners.id AND child.namespace = owners.namespace
      AND owners.tip_count = 1
    """
  end

  @doc false
  def identity_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      def up do
        if repo().__adapter__() == Ecto.Adapters.Postgres do
          execute "ALTER TABLE continuum_runs ADD COLUMN start_id BYTEA NOT NULL DEFAULT uuid_send(gen_random_uuid())"
          execute "ALTER TABLE continuum_activity_results ADD COLUMN task_id UUID"
        else
          # SQLite cannot add a column with a nonconstant default. New
          # starts generate their identity in the Run schema.
          execute "ALTER TABLE continuum_runs ADD COLUMN start_id BLOB"
          execute "UPDATE continuum_runs SET start_id = randomblob(16)"
          execute "ALTER TABLE continuum_activity_results ADD COLUMN task_id TEXT"
        end

        # Older handoffs left completed children on predecessors. Follow
        # recorded links within each namespace to a single surviving tip.
    #{execute_source(child_handoffs_sql())}
      end

      def down do
        execute "ALTER TABLE continuum_activity_results DROP COLUMN task_id"
        execute "ALTER TABLE continuum_runs DROP COLUMN start_id"
      end
    end
    """
  end

  @doc false
  def calendar_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration

      def up do
        execute "ALTER TABLE continuum_recurring_schedules ADD COLUMN cron_expression TEXT"
        execute "ALTER TABLE continuum_recurring_schedules ADD COLUMN time_zone TEXT NOT NULL DEFAULT 'Etc/UTC'"
        execute "ALTER TABLE continuum_recurring_schedules ADD COLUMN last_error TEXT"
      end

      def down do
        # Prevent old runtimes from treating cron definitions as minute intervals.
        if repo().__adapter__() == Ecto.Adapters.Postgres do
          repo().query!("LOCK TABLE continuum_recurring_schedules IN ACCESS EXCLUSIVE MODE")
        end

        if repo().query!("SELECT 1 FROM continuum_recurring_schedules WHERE cron_expression IS NOT NULL LIMIT 1").rows != [] do
          raise "Cannot remove cron support while calendar definitions exist"
        end

        execute "ALTER TABLE continuum_recurring_schedules DROP COLUMN last_error"
        execute "ALTER TABLE continuum_recurring_schedules DROP COLUMN time_zone"
        execute "ALTER TABLE continuum_recurring_schedules DROP COLUMN cron_expression"
      end
    end
    """
  end

  defp recurring_source(module_name) do
    """
    defmodule #{module_name} do
      use Ecto.Migration
      def up do
        #{recurring_up_source()}
      end
      def down do
        #{recurring_down_source()}
      end
    end
    """
  end

  defp recurring_up_source do
    """
    create table(:continuum_recurring_schedules, primary_key: false) do
      add :id, :uuid, primary_key: true
      add :workflow, :text, null: false
      add :version_hash, :bytea, null: false
      add :input, :bytea, null: false
      add :namespace, :text, null: false, default: "default"
      add :attributes, :map, null: false, default: %{}
      add :trace_context, :bytea
      add :every_ms, :bigint, null: false
      add :cron_expression, :text
      add :time_zone, :text, null: false, default: "Etc/UTC"
      add :last_error, :text
      add :next_occurrence_at, :utc_datetime_usec, null: false
      add :overlap_policy, :text, null: false
      add :missed_policy, :text, null: false
      add :max_catch_up, :integer, null: false, default: 10
      add :state, :text, null: false, default: "active"
      add :inserted_at, :utc_datetime_usec, null: false, default: fragment("now()")
    end

    create constraint(:continuum_recurring_schedules, :continuum_recurring_contract,
      check: "every_ms >= 1000 AND max_catch_up BETWEEN 1 AND 100 AND overlap_policy IN ('allow', 'skip') AND missed_policy IN ('skip', 'catch_up') AND state IN ('active', 'paused')")
    create index(:continuum_recurring_schedules, [:next_occurrence_at, :id],
      where: "state = 'active'", name: :continuum_recurring_due_idx)

    alter table(:continuum_schedules) do
      add :recurring_schedule_id, references(:continuum_recurring_schedules, type: :uuid)
      add :occurrence_at, :utc_datetime_usec
    end
    create unique_index(:continuum_schedules, [:recurring_schedule_id, :occurrence_at],
      name: :continuum_schedule_occurrence_idx)
    create constraint(:continuum_schedules, :continuum_schedule_occurrence_pair,
      check: "(recurring_schedule_id IS NULL) = (occurrence_at IS NULL)")
    """
  end

  defp recurring_down_source do
    """
    drop constraint(:continuum_schedules, :continuum_schedule_occurrence_pair)
    drop index(:continuum_schedules, [:recurring_schedule_id, :occurrence_at],
      name: :continuum_schedule_occurrence_idx)
    alter table(:continuum_schedules) do
      remove :occurrence_at
      remove :recurring_schedule_id
    end
    drop table(:continuum_recurring_schedules)
    """
  end

  # SQLite stores `utc_datetime_usec` as ISO 8601 text with six fractional
  # digits, matching what `ecto_sqlite3` writes, so defaults and application
  # writes sort together. `%f` yields milliseconds; the padding supplies the
  # remaining digits.
  @sqlite_now "(strftime('%Y-%m-%dT%H:%M:%f', 'now') || '000Z')"

  @sqlite_up [
    """
    CREATE TABLE continuum_sequences (
      name TEXT NOT NULL PRIMARY KEY,
      value INTEGER NOT NULL
    )
    """,
    "INSERT INTO continuum_sequences (name, value) VALUES ('lease_token', 0)",
    """
    CREATE TABLE continuum_runs (
      id TEXT NOT NULL PRIMARY KEY,
      start_id BLOB NOT NULL DEFAULT (randomblob(16)),
      workflow TEXT NOT NULL,
      version_hash BLOB NOT NULL,
      namespace TEXT NOT NULL DEFAULT 'default',
      idempotency_key TEXT,
      state TEXT NOT NULL,
      input BLOB NOT NULL,
      attributes TEXT NOT NULL DEFAULT '{}',
      result BLOB,
      error BLOB,
      error_stacktrace BLOB,
      trace_context BLOB,
      parent_run_id TEXT,
      parent_command_id BLOB,
      correlation_id TEXT,
      continued_from_run_id TEXT,
      started_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      completed_at TEXT,
      lease_owner TEXT,
      lease_token INTEGER,
      lease_acquired_at TEXT,
      lease_heartbeat_at TEXT,
      lease_expires_at TEXT,
      next_wakeup_at TEXT,
      retention_until TEXT,
      cancel_requested_at TEXT
    )
    """,
    """
    CREATE INDEX continuum_runs_dispatch_idx
      ON continuum_runs (next_wakeup_at)
      WHERE state = 'suspended' AND lease_owner IS NULL
    """,
    """
    CREATE INDEX continuum_runs_lease_idx
      ON continuum_runs (lease_expires_at)
      WHERE lease_owner IS NOT NULL
    """,
    """
    CREATE INDEX continuum_runs_catch_up_idx
      ON continuum_runs (next_wakeup_at, lease_expires_at, id)
      WHERE state IN ('running', 'suspended')
        AND lease_owner IS NOT NULL
        AND lease_token IS NOT NULL
        AND next_wakeup_at IS NOT NULL
    """,
    """
    CREATE INDEX continuum_runs_parent_idx
      ON continuum_runs (parent_run_id)
      WHERE parent_run_id IS NOT NULL
    """,
    """
    CREATE INDEX continuum_runs_correlation_completed_idx
      ON continuum_runs (correlation_id, completed_at)
      WHERE correlation_id IS NOT NULL
    """,
    """
    CREATE INDEX continuum_runs_continued_from_idx
      ON continuum_runs (continued_from_run_id)
      WHERE continued_from_run_id IS NOT NULL
    """,
    "CREATE INDEX continuum_runs_namespace_state_idx ON continuum_runs (namespace, state)",
    """
    CREATE UNIQUE INDEX continuum_runs_ingress_key_idx
      ON continuum_runs (namespace, workflow, idempotency_key)
      WHERE idempotency_key IS NOT NULL
        AND parent_run_id IS NULL
        AND continued_from_run_id IS NULL
    """,
    """
    CREATE TABLE continuum_run_ingress_keys (
      namespace TEXT NOT NULL,
      workflow TEXT NOT NULL,
      idempotency_key TEXT NOT NULL,
      run_id TEXT NOT NULL,
      created_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      PRIMARY KEY (namespace, workflow, idempotency_key)
    )
    """,
    "CREATE INDEX continuum_run_ingress_keys_run_id_index ON continuum_run_ingress_keys (run_id)",
    """
    CREATE TABLE continuum_recurring_schedules (
      id TEXT NOT NULL PRIMARY KEY,
      workflow TEXT NOT NULL,
      version_hash BLOB NOT NULL,
      input BLOB NOT NULL,
      namespace TEXT NOT NULL DEFAULT 'default',
      attributes TEXT NOT NULL DEFAULT '{}',
      trace_context BLOB,
      every_ms INTEGER NOT NULL,
      cron_expression TEXT,
      time_zone TEXT NOT NULL DEFAULT 'Etc/UTC',
      last_error TEXT,
      next_occurrence_at TEXT NOT NULL,
      overlap_policy TEXT NOT NULL,
      missed_policy TEXT NOT NULL,
      max_catch_up INTEGER NOT NULL DEFAULT 10,
      state TEXT NOT NULL DEFAULT 'active',
      inserted_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      CONSTRAINT continuum_recurring_contract CHECK (
        every_ms >= 1000
        AND max_catch_up BETWEEN 1 AND 100
        AND overlap_policy IN ('allow', 'skip')
        AND missed_policy IN ('skip', 'catch_up')
        AND state IN ('active', 'paused')
      )
    )
    """,
    """
    CREATE INDEX continuum_recurring_due_idx
      ON continuum_recurring_schedules (next_occurrence_at, id)
      WHERE state = 'active'
    """,
    """
    CREATE TABLE continuum_schedules (
      id TEXT NOT NULL PRIMARY KEY,
      run_id TEXT NOT NULL,
      workflow TEXT NOT NULL,
      version_hash BLOB NOT NULL,
      input BLOB NOT NULL,
      namespace TEXT NOT NULL DEFAULT 'default',
      attributes TEXT NOT NULL DEFAULT '{}',
      trace_context BLOB,
      scheduled_at TEXT NOT NULL,
      state TEXT NOT NULL DEFAULT 'scheduled',
      attempt INTEGER NOT NULL DEFAULT 0,
      claimed_at TEXT,
      started_at TEXT,
      last_error TEXT,
      inserted_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      recurring_schedule_id TEXT REFERENCES continuum_recurring_schedules (id),
      occurrence_at TEXT,
      CONSTRAINT continuum_schedule_occurrence_pair
        CHECK ((recurring_schedule_id IS NULL) = (occurrence_at IS NULL))
    )
    """,
    """
    CREATE INDEX continuum_schedules_due_idx
      ON continuum_schedules (scheduled_at, id)
      WHERE state IN ('scheduled', 'starting')
    """,
    """
    CREATE UNIQUE INDEX continuum_schedule_occurrence_idx
      ON continuum_schedules (recurring_schedule_id, occurrence_at)
    """,
    """
    CREATE TABLE continuum_events (
      run_id TEXT NOT NULL,
      seq INTEGER NOT NULL,
      event_type TEXT NOT NULL,
      payload BLOB NOT NULL,
      inserted_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      PRIMARY KEY (run_id, seq)
    ) WITHOUT ROWID
    """,
    """
    CREATE TABLE continuum_signals (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      run_id TEXT NOT NULL,
      correlation_id TEXT,
      name TEXT NOT NULL,
      delivery_id TEXT,
      payload BLOB NOT NULL,
      delivered INTEGER NOT NULL DEFAULT 0,
      inserted_at TEXT NOT NULL DEFAULT #{@sqlite_now}
    )
    """,
    """
    CREATE INDEX continuum_signals_pending_idx
      ON continuum_signals (run_id, name)
      WHERE delivered = 0
    """,
    """
    CREATE UNIQUE INDEX continuum_signals_delivery_key_idx
      ON continuum_signals (correlation_id, name, delivery_id)
      WHERE delivery_id IS NOT NULL
    """,
    """
    CREATE TABLE continuum_timers (
      id TEXT NOT NULL PRIMARY KEY,
      run_id TEXT NOT NULL,
      fires_at TEXT NOT NULL,
      fired INTEGER NOT NULL DEFAULT 0,
      owner_seq INTEGER
    )
    """,
    """
    CREATE INDEX continuum_timers_due_idx
      ON continuum_timers (fires_at)
      WHERE fired = 0
    """,
    "CREATE INDEX continuum_timers_run_id_index ON continuum_timers (run_id)",
    """
    CREATE TABLE continuum_activity_tasks (
      id TEXT NOT NULL PRIMARY KEY,
      run_id TEXT NOT NULL,
      lineage_id TEXT,
      parent_task_id TEXT REFERENCES continuum_activity_tasks (id) ON DELETE SET NULL,
      seq INTEGER NOT NULL,
      queue TEXT NOT NULL DEFAULT 'default',
      priority INTEGER NOT NULL DEFAULT 0,
      mfa BLOB NOT NULL,
      attempt INTEGER NOT NULL DEFAULT 1,
      state TEXT NOT NULL,
      scheduled_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      available_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      lease_owner TEXT,
      lease_expires_at TEXT,
      last_heartbeat_at TEXT,
      heartbeat_details BLOB,
      result BLOB,
      error BLOB
    )
    """,
    """
    CREATE INDEX continuum_activity_tasks_pickup_idx
      ON continuum_activity_tasks (queue, priority DESC, available_at, scheduled_at)
      WHERE state = 'available'
    """,
    """
    CREATE INDEX continuum_activity_tasks_lineage_id_scheduled_at_index
      ON continuum_activity_tasks (lineage_id, scheduled_at)
    """,
    """
    CREATE INDEX continuum_activity_tasks_run_id_index
      ON continuum_activity_tasks (run_id)
    """,
    """
    CREATE INDEX continuum_activity_tasks_parent_task_id_index
      ON continuum_activity_tasks (parent_task_id)
    """,
    """
    CREATE TABLE continuum_activity_attempts (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      task_id TEXT NOT NULL,
      run_id TEXT NOT NULL,
      lineage_id TEXT NOT NULL,
      attempt INTEGER NOT NULL,
      outcome TEXT NOT NULL,
      error BLOB,
      recorded_at TEXT NOT NULL DEFAULT #{@sqlite_now}
    )
    """,
    """
    CREATE UNIQUE INDEX continuum_activity_attempts_task_id_attempt_index
      ON continuum_activity_attempts (task_id, attempt)
    """,
    """
    CREATE INDEX continuum_activity_attempts_lineage_id_recorded_at_index
      ON continuum_activity_attempts (lineage_id, recorded_at)
    """,
    """
    CREATE TABLE continuum_activity_operations (
      id TEXT NOT NULL PRIMARY KEY,
      task_id TEXT NOT NULL,
      successor_task_id TEXT,
      run_id TEXT NOT NULL,
      lineage_id TEXT NOT NULL,
      action TEXT NOT NULL,
      classification TEXT,
      operator TEXT NOT NULL,
      reason TEXT NOT NULL,
      retry_policy BLOB,
      inserted_at TEXT NOT NULL DEFAULT #{@sqlite_now}
    )
    """,
    """
    CREATE INDEX continuum_activity_operations_lineage_id_inserted_at_index
      ON continuum_activity_operations (lineage_id, inserted_at)
    """,
    """
    CREATE UNIQUE INDEX continuum_activity_operations_successor_task_id_index
      ON continuum_activity_operations (successor_task_id)
    """,
    """
    CREATE TABLE continuum_activity_results (
      activity_module TEXT NOT NULL,
      idempotency_key TEXT NOT NULL,
      run_id TEXT NOT NULL,
      task_id TEXT,
      seq INTEGER NOT NULL,
      result BLOB NOT NULL,
      completed_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      PRIMARY KEY (activity_module, idempotency_key)
    )
    """,
    "CREATE INDEX continuum_activity_results_run_id_index ON continuum_activity_results (run_id)",
    """
    CREATE TABLE continuum_snapshots (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      run_id TEXT NOT NULL,
      through_seq INTEGER NOT NULL,
      version_hash BLOB NOT NULL,
      format_version INTEGER NOT NULL DEFAULT 1,
      payload BLOB NOT NULL,
      taken_at TEXT NOT NULL DEFAULT #{@sqlite_now}
    )
    """,
    """
    CREATE UNIQUE INDEX continuum_snapshots_run_seq_idx
      ON continuum_snapshots (run_id, through_seq)
    """,
    """
    CREATE INDEX continuum_snapshots_latest_idx
      ON continuum_snapshots (run_id, through_seq DESC)
    """,
    """
    CREATE TABLE continuum_workflow_versions (
      workflow TEXT NOT NULL,
      version_hash BLOB NOT NULL,
      entrypoint TEXT NOT NULL,
      registered_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      PRIMARY KEY (workflow, version_hash)
    )
    """,
    """
    CREATE TABLE continuum_health_reviews (
      finding_type TEXT NOT NULL,
      subject_id TEXT NOT NULL,
      fingerprint TEXT NOT NULL,
      reviewed_by TEXT,
      reason TEXT,
      reviewed_at TEXT NOT NULL DEFAULT #{@sqlite_now},
      PRIMARY KEY (finding_type, subject_id, fingerprint)
    )
    """
  ]

  @sqlite_tables ~w(
    continuum_health_reviews
    continuum_workflow_versions
    continuum_snapshots
    continuum_activity_results
    continuum_activity_operations
    continuum_activity_attempts
    continuum_activity_tasks
    continuum_timers
    continuum_signals
    continuum_events
    continuum_schedules
    continuum_recurring_schedules
    continuum_run_ingress_keys
    continuum_runs
    continuum_sequences
  )

  @doc false
  def sqlite_migration_source(module_name) do
    up = Enum.map_join(@sqlite_up, "\n\n", &execute_source/1)

    down =
      Enum.map_join(@sqlite_tables, "\n", &~s|    execute "DROP TABLE IF EXISTS #{&1}"|)

    """
    defmodule #{module_name} do
      use Ecto.Migration

      # Continuum's SQLite schema for ecto_sqlite3. Timestamps are ISO 8601
      # text with microseconds, UUIDs are text, and terms are BLOBs.

      def up do
    #{up}
      end

      def down do
    #{down}
      end
    end
    """
  end

  defp execute_source(sql) do
    lines = sql |> String.trim() |> String.split("\n")

    case lines do
      [line] ->
        ~s|    execute #{inspect(line)}|

      lines ->
        body = Enum.map_join(lines, "\n", &("    " <> &1))
        ~s|    execute """\n#{body}\n    """|
    end
  end
end
