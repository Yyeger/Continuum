defmodule Continuum.Multi do
  @moduledoc """
  Atomically enqueue workflows or deliver signals alongside application changes in `Ecto.Multi`.

  The transaction's repo must be the selected Continuum instance's repo, and
  the instance must use a durable journal (PostgreSQL or SQLite).
  Enqueueing only inserts durable work: the dispatcher acquires a lease and
  starts an engine after commit. No engine or activity starts in the caller's
  transaction, and no after-commit callback is needed for recovery.

  On SQLite, run the transaction with `mode: :immediate` (or configure the
  repo's `default_transaction_mode: :immediate`) so it holds the writer lock
  from its first statement.
  """

  alias Continuum.Runtime.{Instance, Journal}

  @doc """
  Adds a workflow enqueue operation to a Multi.

  `input` and `opts` may each be a value or a one-argument function of prior
  Multi changes. Options are `:instance`, `:run_id`, `:idempotency_key`,
  `:namespace`, `:attributes`, and `:trace_context`.

      Ecto.Multi.new()
      |> Ecto.Multi.insert(:order, changeset)
      |> Continuum.Multi.enqueue(:workflow, OrderFlow,
        fn %{order: order} -> %{order_id: order.id} end,
        fn %{order: order} -> [idempotency_key: "order:\#{order.id}"] end)
      |> Repo.transaction()

  The named change is `%{run_id: id, status: :enqueued | :existing}`. Reusing
  an idempotency key returns the original root ID, including after pruning;
  it does not replace its input or metadata. Other Multi operations still run
  on a duplicate, so give business writes their own uniqueness constraints.

  Any later Multi failure rolls back both the run and its ingress key. An
  unleased row is intentional here: only the dispatcher may acquire its first
  lease after commit. Keep a dispatcher enabled for this repo. An instance
  without a durable journal returns `{:error, :postgres_journal_required}`.
  """
  @spec enqueue(Ecto.Multi.t(), Ecto.Multi.name(), module(), term(), keyword() | function()) ::
          Ecto.Multi.t()
  def enqueue(multi, name, workflow, input, opts \\ []) do
    Ecto.Multi.run(multi, name, fn repo, changes ->
      Continuum.Runtime.Context.reject_read_only!(:enqueue)

      opts =
        opts
        |> resolve(changes)
        |> Keyword.validate!([
          :instance,
          :run_id,
          :idempotency_key,
          :namespace,
          :attributes,
          :trace_context
        ])

      instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

      with :ok <- validate_instance(repo, instance) do
        Instance.journal(instance).enqueue_run(
          instance,
          Keyword.get_lazy(opts, :run_id, &Ecto.UUID.generate/0),
          workflow,
          resolve(input, changes),
          opts
        )
      end
    end)
  end

  @doc """
  Adds a uniquely identified signal to a running workflow's mailbox.

  The named change is `:delivered` or `:duplicate`. Supply a `:delivery_id`
  with the same scope and validation as `Continuum.signal_unique/5`. The
  run ID, payload and options can each be a function of earlier changes.
  The signal name is an atom. Options also accept `:instance` and `:namespace`.

      Ecto.Multi.new()
      |> Ecto.Multi.insert(:payment, changeset)
      |> Continuum.Multi.signal(:notify, run_id, :paid,
        fn %{payment: payment} -> payment.id end, delivery_id: event_id)
      |> Continuum.Multi.transaction(Repo)

  A later failure rolls back the signal and its delivery ID. Duplicates
  still run other Multi operations. Use a unique key on application writes
  as well. A missing, mismatched or terminal target fails the Multi.
  """
  @doc since: "0.12.0"
  @spec signal(
          Ecto.Multi.t(),
          Ecto.Multi.name(),
          binary() | function(),
          atom(),
          term(),
          keyword() | function()
        ) :: Ecto.Multi.t()
  def signal(multi, key, run_id, name, payload, opts) when is_atom(name) do
    Continuum.Runtime.Context.reject_read_only!(:signal)

    Ecto.Multi.run(multi, key, fn repo, changes ->
      Continuum.Runtime.Context.reject_read_only!(:signal)
      opts = opts |> resolve(changes) |> Keyword.validate!([:instance, :namespace, :delivery_id])
      instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

      with :ok <- validate_instance(repo, instance) do
        Continuum.signal_unique(
          resolve(run_id, changes),
          name,
          resolve(payload, changes),
          opts[:delivery_id],
          Keyword.put(opts, :instance, instance)
        )
      end
    end)
  end

  @doc """
  Runs a Multi and wakes local workflows after a successful outer commit.

  Accepts repo transaction options and returns the usual Ecto Multi result.
  SQLite defaults to `mode: :immediate`. Use this as the outer transaction for
  prompt local delivery. When the application owns the outer transaction
  (including a plain `Repo.transaction(multi)`), PostgreSQL notifies listeners
  on commit and the signal router's catch-up scan recovers committed mail on
  either database. Keep that router enabled.
  """
  @doc since: "0.12.0"
  @spec transaction(Ecto.Multi.t(), module(), keyword()) ::
          {:ok, map()} | {:error, Ecto.Multi.name(), term(), map()}
  def transaction(%Ecto.Multi{} = multi, repo, opts \\ []) do
    Continuum.Runtime.Context.reject_read_only!(:transaction)
    Continuum.Runtime.SQL.transaction(repo, multi, opts)
  end

  @doc """
  Schedules a one-shot workflow in the same transaction as application writes.

  The named change is the schedule ID. Input, UTC due time, and options may
  each be a value or a one-argument function of earlier Multi changes.
  Accepts the same options as `Continuum.Schedules.schedule_at/4`. The runner
  can dispatch a due schedule once the transaction commits. A later Multi
  error rolls back the schedule. On SQLite use `mode: :immediate`.
  """
  @doc since: "0.9.3"
  @spec schedule_at(
          Ecto.Multi.t(),
          Ecto.Multi.name(),
          module(),
          term(),
          DateTime.t() | function(),
          keyword() | function()
        ) :: Ecto.Multi.t()
  def schedule_at(multi, name, workflow, input, due_at, opts \\ []) do
    Ecto.Multi.run(multi, name, fn repo, changes ->
      opts =
        opts
        |> resolve(changes)
        |> Keyword.validate!([:instance, :id, :run_id, :namespace, :attributes, :trace_context])

      instance = Instance.lookup(Keyword.get(opts, :instance, Continuum))

      with :ok <- validate_instance(repo, instance) do
        Continuum.Schedules.schedule_at(
          workflow,
          resolve(input, changes),
          resolve(due_at, changes),
          Keyword.put(opts, :instance, instance)
        )
      end
    end)
  end

  defp validate_instance(repo, instance) do
    cond do
      instance.repo != repo -> {:error, :repo_mismatch}
      not Journal.durable?(Instance.journal(instance)) -> {:error, :postgres_journal_required}
      true -> :ok
    end
  end

  defp resolve(value, changes) when is_function(value, 1), do: value.(changes)
  defp resolve(value, _changes), do: value
end
