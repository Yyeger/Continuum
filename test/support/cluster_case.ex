defmodule Continuum.Test.ClusterCase do
  @moduledoc false

  use ExUnit.CaseTemplate

  import Ecto.Query

  using do
    quote do
      import Continuum.Test.ClusterCase

      alias Continuum.Runtime.{ActivityWorker, Dispatcher, Engine, Journal, Recovery}
      alias Continuum.Schema.{ActivityTask, Event, Run}
      alias Continuum.Test.{ClusterFlows, Repo}

      import Ecto.Query

      @moduletag :cluster
    end
  end

  setup_all do
    unless System.get_env("CONTINUUM_CLUSTER_TEST") == "1" do
      raise "cluster tests require CONTINUUM_CLUSTER_TEST=1; run `mix test.cluster`"
    end

    ensure_distributed!()
    :ok
  end

  setup do
    truncate_continuum_tables()
    on_exit(fn -> truncate_continuum_tables() end)
    :ok
  end

  def start_peer!(name) do
    name = :"#{name}_#{System.unique_integer([:positive])}"

    case :peer.start_link(%{
           name: name,
           args: peer_args(),
           env: [{~c"MIX_ENV", ~c"test"}, {~c"CONTINUUM_CLUSTER_TEST", ~c"1"}],
           wait_boot: 15_000
         }) do
      {:ok, pid, node} ->
        bootstrap_peer!(node)
        %{pid: pid, node: node}

      {:ok, pid} ->
        node = :peer.get_state(pid).node
        bootstrap_peer!(node)
        %{pid: pid, node: node}

      {:error, reason} ->
        raise "failed to start peer #{inspect(name)}: #{inspect(reason)}"
    end
  end

  def stop_peer(%{pid: pid}) do
    :peer.stop(pid)
  catch
    :exit, _ -> :ok
  end

  def peer_call(%{node: node}, module, function, args \\ [], timeout \\ 15_000) do
    :erpc.call(node, module, function, args, timeout)
  end

  def wait_until(fun, attempts \\ 60)

  def wait_until(fun, attempts) when attempts > 0 do
    if fun.() do
      assert true
    else
      Process.sleep(50)
      wait_until(fun, attempts - 1)
    end
  end

  def wait_until(_fun, 0), do: flunk("condition did not become true")

  @doc """
  Poll a dispatcher on `peer` until it claims at least one item, mirroring how
  the dispatcher actually runs in production (on a tick). A single `dispatch_once`
  can legitimately return `{:ok, 0}` when the run lease/state has not settled yet;
  asserting a single poll is what made these tests flaky.
  """
  def dispatch_until_claimed(peer, dispatcher, opts, attempts \\ 100)

  def dispatch_until_claimed(peer, dispatcher, opts, attempts) when attempts > 0 do
    case peer_call(peer, dispatcher, :dispatch_once, [opts]) do
      {:ok, claimed} when claimed >= 1 ->
        {:ok, claimed}

      _other ->
        Process.sleep(50)
        dispatch_until_claimed(peer, dispatcher, opts, attempts - 1)
    end
  end

  def dispatch_until_claimed(peer, dispatcher, _opts, 0) do
    flunk("#{inspect(dispatcher)} on #{inspect(peer.node)} did not claim any work")
  end

  @doc """
  Deterministically fast-forward a run and its activity tasks to lease-expired,
  simulating the death of the owning node without waiting out a real lease TTL.
  Mirrors how the single-node lease/recovery tests force expiry via SQL.
  """
  def force_expire_leases!(run_id) do
    past = DateTime.add(DateTime.utc_now(), -60, :second)

    Continuum.Test.Repo.update_all(
      from(r in Continuum.Schema.Run, where: r.id == ^run_id),
      set: [lease_expires_at: past]
    )

    Continuum.Test.Repo.update_all(
      from(t in Continuum.Schema.ActivityTask, where: t.run_id == ^run_id),
      set: [lease_expires_at: past]
    )

    :ok
  end

  def truncate_continuum_tables do
    Continuum.Test.Repo.query!("""
    TRUNCATE continuum_activity_operations,
             continuum_activity_attempts,
             continuum_activity_results,
             continuum_activity_tasks,
             continuum_events,
             continuum_runs,
             continuum_signals,
             continuum_timers,
             continuum_snapshots,
             continuum_workflow_versions
    RESTART IDENTITY CASCADE
    """)
  end

  defp ensure_distributed! do
    if Node.alive?() do
      :ok
    else
      start_distribution!()
    end
  end

  defp start_distribution! do
    case do_start_distribution() do
      :ok ->
        :ok

      {:error, reason} ->
        case System.cmd("epmd", ["-daemon"], stderr_to_stdout: true) do
          {_, 0} -> retry_distribution(20)
          {output, _} -> raise "failed to start epmd after #{inspect(reason)}: #{output}"
        end
    end
  end

  # On a cold runner epmd can return before its daemon accepts registrations.
  # Retry only node startup, never the cluster scenario itself.
  defp retry_distribution(attempts) do
    Process.sleep(50)

    case do_start_distribution() do
      :ok -> :ok
      {:error, _} when attempts > 1 -> retry_distribution(attempts - 1)
      {:error, reason} -> raise "failed to start distributed node: #{inspect(reason)}"
    end
  end

  defp do_start_distribution do
    name = :"continuum_origin_#{System.unique_integer([:positive])}"

    case Node.start(name, :shortnames) do
      {:ok, _pid} -> :ok
      {:error, {:already_started, _pid}} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp peer_args do
    :code.get_path()
    |> Enum.flat_map(fn path -> [~c"-pa", path] end)
  end

  defp bootstrap_peer!(node) do
    config = Application.fetch_env!(:continuum, Continuum.Test.Repo)

    result =
      :erpc.call(
        node,
        Continuum.Test.ClusterNode,
        :bootstrap,
        [config],
        15_000
      )

    unless result == :ok do
      raise "peer #{inspect(node)} bootstrap failed: #{inspect(result)}"
    end
  end
end

defmodule Continuum.Test.ClusterNode do
  @moduledoc false

  def bootstrap(repo_config) do
    Application.put_env(:continuum, Continuum.Test.Repo, repo_config)

    Application.put_env(:continuum, :repo, Continuum.Test.Repo)
    Application.put_env(:continuum, :ecto_repos, [Continuum.Test.Repo])
    Application.put_env(:continuum, :dispatcher, false)
    Application.put_env(:continuum, :activity_worker, false)
    Application.put_env(:continuum, :timer_wheel, false)
    Application.put_env(:continuum, :signal_router, listen?: false)
    Application.put_env(:continuum, :recovery, false)

    {:ok, _} = Application.ensure_all_started(:telemetry)
    {:ok, _} = Application.ensure_all_started(:postgrex)
    {:ok, _} = Application.ensure_all_started(:ecto_sql)

    {:ok, _} = Application.ensure_all_started(:continuum)
    start_repo_child()
    start_runtime_child()

    Continuum.VersionRegistry.ensure_registered(Continuum.Test.ClusterFlows.SideEffectFlow)
    Continuum.VersionRegistry.ensure_registered(Continuum.Test.ClusterFlows.SignalFlow)
    Continuum.VersionRegistry.ensure_registered(Continuum.Test.ClusterFlows.ActivityFlow)
    Continuum.VersionRegistry.ensure_registered(Continuum.Test.ClusterFlows.ApprovalFlow)

    :ok
  end

  def disconnect_repo do
    Supervisor.terminate_child(Continuum.Supervisor, Continuum.Test.Repo)
  end

  def reconnect_repo do
    case Supervisor.restart_child(Continuum.Supervisor, Continuum.Test.Repo) do
      {:ok, _pid} -> :ok
      {:ok, _pid, _info} -> :ok
      {:error, :running} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp start_repo_child do
    if Process.whereis(Continuum.Test.Repo) do
      :ok
    else
      case Supervisor.start_child(Continuum.Supervisor, Continuum.Test.Repo) do
        {:ok, _pid} -> :ok
        {:error, {:already_started, _pid}} -> :ok
      end
    end
  end

  defp start_runtime_child do
    child_spec = %{
      id: Continuum.Test.ClusterRuntimeSupervisor,
      start:
        {Supervisor, :start_link,
         [
           Continuum.children(),
           [strategy: :one_for_one, name: Continuum.Test.ClusterRuntimeSupervisor]
         ]},
      type: :supervisor
    }

    case Supervisor.start_child(Continuum.Supervisor, child_spec) do
      {:ok, _pid} -> :ok
      {:error, {:already_started, _pid}} -> :ok
    end
  end
end
