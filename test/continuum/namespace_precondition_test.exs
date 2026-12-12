defmodule Continuum.NamespacePreconditionTest do
  use Continuum.Test.DataCase, async: false

  alias Continuum.Runtime.{Instance, Lease}
  alias Continuum.Runtime.Journal.{InMemory, Postgres}
  alias Continuum.Schema.{Event, Run, Signal}

  defmodule ApprovalFlow do
    use Continuum.Workflow, version: 1

    def run(_input) do
      approved = await(signal(:approved))
      {:ok, approved}
    end
  end

  # Interleave a replacement immediately after an authorized read, without
  # sleeping or relying on a particular process winning a database race.
  defmodule RacingRepo do
    def query(sql, params) do
      result = Repo.query(sql, params)
      if match?({:target, _}, Process.get(__MODULE__)), do: after_target()
      result
    end

    defp after_target do
      {:target, action} = Process.delete(__MODULE__)
      action.()
    end

    defdelegate transaction(fun, opts), to: Repo
    defdelegate in_transaction?(), to: Repo
    defdelegate rollback(reason), to: Repo

    def after_read(number, action) do
      Process.put(__MODULE__, {number, action})
      %{Instance.default() | repo: __MODULE__}
    end

    def one(query) do
      row = Repo.one(query)

      case Process.get(__MODULE__) do
        {1, action} ->
          Process.delete(__MODULE__)
          action.()

        {number, action} ->
          Process.put(__MODULE__, {number - 1, action})

        nil ->
          :ok
      end

      row
    end
  end

  setup do
    Repo.delete_all(Signal)
    Repo.delete_all(Event)
    Repo.delete_all(Run)
    Continuum.Test.reset_in_memory!()
    :ok
  end

  test "guards every Postgres run-id operation without mutation" do
    {:ok, run_id} =
      Continuum.start(ApprovalFlow, %{}, journal: Postgres, namespace: "tenant-a")

    assert_eventually(fn -> Repo.get!(Run, run_id).state == "suspended" end)

    assert {:error, :not_found} = Continuum.get_run(run_id, namespace: "tenant-b")

    assert {:error, :not_found} =
             Continuum.set_attributes(run_id, %{crossed: true}, namespace: "tenant-b")

    assert {:error, :not_found} =
             Continuum.signal(run_id, :approved, %{by: "wrong"},
               journal: Postgres,
               namespace: "tenant-b"
             )

    assert {:error, :not_found} =
             Continuum.cancel(run_id, journal: Postgres, namespace: "tenant-b")

    assert {:error, :not_found} =
             Continuum.await(run_id, 0, journal: Postgres, namespace: "tenant-b")

    persisted = Repo.get!(Run, run_id)
    assert persisted.state == "suspended"
    assert persisted.attributes == %{}
    assert Repo.aggregate(Signal, :count) == 0

    assert :ok =
             Continuum.set_attributes(run_id, %{region: "eu"}, namespace: "tenant-a")

    assert {:ok, %{namespace: "tenant-a", attributes: %{"region" => "eu"}}} =
             Continuum.get_run(run_id, namespace: "tenant-a")

    assert :ok =
             Continuum.signal(run_id, :approved, %{by: "owner"},
               journal: Postgres,
               namespace: "tenant-a"
             )

    assert {:ok, %{state: :completed, result: {:ok, %{by: "owner"}}}} =
             Continuum.await(run_id, 1_000, journal: Postgres, namespace: "tenant-a")
  end

  test "same-namespace cancellation succeeds" do
    {:ok, run_id} =
      Continuum.start(ApprovalFlow, %{}, journal: Postgres, namespace: "tenant-a")

    assert_eventually(fn -> Repo.get!(Run, run_id).state == "suspended" end)

    assert :ok = Continuum.cancel(run_id, journal: Postgres, namespace: "tenant-a")
    assert Repo.get!(Run, run_id).state == "cancelled"
  end

  test "a guarded remote cancellation reaches an upgraded engine immediately" do
    registry = __MODULE__.EmptyRegistry
    start_supervised!({Registry, keys: :unique, name: registry})
    {:ok, id} = Continuum.start(ApprovalFlow, %{}, journal: Postgres, namespace: "tenant-a")
    assert_eventually(fn -> Repo.get!(Run, id).state == "suspended" end)

    # Hide the local registration so this caller must forward through :pg.
    instance = %{Instance.default() | registry: registry}

    assert :ok =
             Continuum.cancel(id, instance: instance, journal: Postgres, namespace: "tenant-a")

    assert Repo.get!(Run, id).state == "cancelled"
  end

  test "a legacy remote owner receives no guarded call and picks up the request on renewal" do
    id = start_unleased()
    {:ok, lease} = Lease.acquire(id, repo: Repo, owner: "legacy-node")
    name = "retired_input_" <> Ecto.UUID.generate()

    Repo.update_all(from(r in Run, where: r.id == ^id),
      set: [input: <<131, 119, byte_size(name), name::binary>>]
    )

    parent = self()

    legacy =
      spawn(fn ->
        receive do
          {:"$gen_call", from, message} ->
            send(parent, {:legacy_call, message})
            GenServer.reply(from, :ok)
        end
      end)

    on_exit(fn -> Process.exit(legacy, :kill) end)
    :ok = :pg.join(:continuum, {Instance.default().name, id}, legacy)

    assert {:error, :not_found} = Continuum.Observer.cancel_run(id, namespace: "tenant-b")
    refute Repo.get!(Run, id).cancel_requested_at
    assert {:error, :owned_elsewhere} = Continuum.Observer.cancel_run(id, namespace: "tenant-a")
    assert Process.alive?(legacy)
    refute_received {:legacy_call, _}
    assert {:ok, :cancel_requested} = Lease.renew(id, lease.owner, lease.token, repo: Repo)

    # The original protocol remains available for calls without a namespace.
    assert :ok = Continuum.cancel(id, journal: Postgres)
    assert_received {:legacy_call, :cancel}
  end

  test "a replacement after contract lookup cannot receive a signal or a wakeup" do
    for delivery <- [:ordinary, :unique] do
      id = start_unleased()
      instance = RacingRepo.after_read(:target, fn -> replace_run(id) end)
      opts = [instance: instance, journal: Postgres, namespace: "tenant-a"]

      result =
        case delivery do
          :ordinary -> Continuum.signal(id, :approved, :private, opts)
          :unique -> Continuum.signal_unique(id, :approved, :private, "delivery", opts)
        end

      assert {:error, :not_found} = result
      assert %{namespace: "tenant-b", next_wakeup_at: nil} = Repo.get!(Run, id)
      refute Repo.exists?(Signal)
    end
  end

  test "guarded cancellation cannot acquire a replacement lease or record a pending request" do
    for stage <- [:acquire, :request] do
      id = start_unleased()

      if stage == :request do
        assert {:ok, _} = Lease.acquire(id, repo: Repo, owner: "unreachable")
      end

      # For an unreachable owner the second read classifies the failed lease
      # acquisition just before the cancellation request is recorded.
      read = if stage == :acquire, do: 1, else: 2
      instance = RacingRepo.after_read(read, fn -> replace_run(id) end)

      assert {:error, :not_found} =
               Continuum.cancel(id, instance: instance, journal: Postgres, namespace: "tenant-a")

      assert %{
               namespace: "tenant-b",
               state: "running",
               lease_token: nil,
               cancel_requested_at: nil
             } =
               Repo.get!(Run, id)
    end
  end

  test "a stale local cancellation cannot stop the engine registered for the replacement" do
    id = start_unleased()

    instance =
      RacingRepo.after_read(1, fn ->
        Repo.delete!(Repo.get!(Run, id))

        {:ok, ^id} =
          Continuum.start(ApprovalFlow, %{}, journal: Postgres, namespace: "tenant-b", run_id: id)
      end)

    assert {:error, :not_found} =
             Continuum.cancel(id, instance: instance, journal: Postgres, namespace: "tenant-a")

    assert [{pid, _}] = Registry.lookup(Continuum.Runtime.Registry, id)
    assert Process.alive?(pid)

    assert_eventually(fn ->
      match?(%{namespace: "tenant-b", state: "suspended"}, Repo.get!(Run, id))
    end)

    assert :ok = Continuum.cancel(id, journal: Postgres, namespace: "tenant-b")
  end

  test "guarded await rechecks the journal after receiving a replacement's broadcast" do
    id = start_unleased()

    instance =
      RacingRepo.after_read(1, fn ->
        replace_run(id)
        Postgres.complete!(Instance.default(), id, :private, nil)
      end)

    assert {:error, :not_found} =
             Continuum.await(id, 1_000,
               instance: instance,
               journal: Postgres,
               namespace: "tenant-a"
             )

    refute_received {:run_finished, ^id, _, _}
  end

  test "await pins the first start even if a replacement uses the same namespace" do
    for opts <- [[], [namespace: "tenant-a"]], stage <- [:target, 1] do
      id = start_unleased()

      instance =
        RacingRepo.after_read(stage, fn ->
          # Replace before the first poll or after the waiter read a pending
          # row, with both completion messages queued for the same UUID.
          Postgres.complete!(Instance.default(), id, :original, nil)
          Repo.delete!(Repo.get!(Run, id))

          :ok =
            Postgres.start_run(Instance.default(), id, ApprovalFlow, %{}, namespace: "tenant-a")

          :ok = Postgres.complete!(Instance.default(), id, :replacement, nil)
        end)

      assert {:error, :not_found} =
               Continuum.await(id, 1_000, [instance: instance, journal: Postgres] ++ opts)

      refute_received {:run_finished, ^id, _, _}
      assert {:ok, %{result: :replacement}} = Continuum.await(id, 0, [journal: Postgres] ++ opts)
    end
  end

  test "a replacement continuation cannot redirect an await after its terminal poll" do
    id = start_unleased()
    successor = Ecto.UUID.generate()
    :ok = Postgres.complete!(Instance.default(), id, {:continued, :user_data}, nil)

    instance =
      RacingRepo.after_read(1, fn ->
        Repo.delete!(Repo.get!(Run, id))
        :ok = Postgres.start_run(Instance.default(), id, ApprovalFlow, %{}, namespace: "tenant-a")
        event = %{type: :run_continued_as_new, seq: 0, next_run_id: successor}
        ^id = Postgres.continue_as_new!(Instance.default(), id, successor, %{}, event, nil)
        :ok = Postgres.complete!(Instance.default(), successor, :replacement, nil)
      end)

    assert {:error, :not_found} =
             Continuum.await(id, 1_000,
               instance: instance,
               journal: Postgres,
               namespace: "tenant-a"
             )
  end

  defp start_unleased do
    id = Ecto.UUID.generate()
    :ok = Postgres.start_run(Instance.default(), id, ApprovalFlow, %{}, namespace: "tenant-a")
    id
  end

  defp replace_run(id) do
    Repo.delete!(Repo.get!(Run, id))
    :ok = Postgres.start_run(Instance.default(), id, ApprovalFlow, %{}, namespace: "tenant-b")
  end

  test "guards in-memory signal and await operations" do
    {:ok, run_id} =
      Continuum.Test.start_synchronous(ApprovalFlow, %{}, namespace: "tenant-a")

    assert {:error, :not_found} =
             Continuum.signal(run_id, :approved, :wrong,
               journal: InMemory,
               namespace: "tenant-b"
             )

    assert {:error, :not_found} =
             Continuum.await(run_id, 0, journal: InMemory, namespace: "tenant-b")

    assert :ok =
             Continuum.signal(run_id, :approved, :right,
               journal: InMemory,
               namespace: "tenant-a"
             )

    assert {:ok, %{state: :completed, result: {:ok, :right}}} =
             Continuum.await(run_id, 1_000, journal: InMemory, namespace: "tenant-a")
  end

  test "rejects invalid namespace preconditions" do
    run_id = Ecto.UUID.generate()

    assert {:error, {:invalid_namespace, nil}} = Continuum.get_run(run_id, namespace: nil)

    assert {:error, {:invalid_namespace, :tenant}} =
             Continuum.await(run_id, 0, namespace: :tenant)
  end

  defp assert_eventually(fun, attempts \\ 100)

  defp assert_eventually(fun, attempts) when attempts > 0 do
    if fun.() do
      assert true
    else
      Process.sleep(10)
      assert_eventually(fun, attempts - 1)
    end
  end

  defp assert_eventually(_fun, 0), do: flunk("condition did not become true")
end
