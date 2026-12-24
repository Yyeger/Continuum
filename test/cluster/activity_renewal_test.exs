defmodule Continuum.Cluster.ActivityRenewalTest do
  use Continuum.Test.ClusterCase, async: false

  test "a competing worker cannot steal a renewed task and a fresh node replays its result" do
    assert {:ok, _} = Continuum.VersionRegistry.ensure_registered(ClusterFlows.ApprovalFlow)
    Process.register(self(), ClusterFlows.SlowCall)
    run_id = commit_slow_call()

    # The worker VM is gone. Only the run lease needs to expire, since the
    # activity result is already committed and the workflow awaits approval.
    assert {1, _} =
             Repo.update_all(from(r in Run, where: r.id == ^run_id),
               set: [lease_expires_at: DateTime.add(DateTime.utc_now(), -60, :second)]
             )

    opts = [journal: Journal.Postgres]

    assert {:ok, :delivered} =
             Continuum.signal_unique(run_id, :approval, :approved, "decision-1", opts)

    assert {:ok, :duplicate} =
             Continuum.signal_unique(run_id, :approval, :approved, "decision-1", opts)

    replacement = start_peer!(:renewal_replacement)

    try do
      assert {:ok, 1} = dispatch_until_claimed(replacement, Dispatcher, owner: "replacement")

      assert {:ok, %{state: :completed, result: {:approved, "answer"}}} =
               Engine.await(run_id, 5_000, journal: Journal.Postgres)

      assert {:ok, 0} = peer_call(replacement, ActivityWorker.Dispatcher, :dispatch_once, [[]])

      assert %ActivityTask{attempt: 1, state: "completed"} =
               Repo.get_by!(ActivityTask, run_id: run_id)

      history = Journal.Postgres.load(Continuum.Runtime.Instance.default(), run_id)

      Continuum.Test.assert_replays(
        ClusterFlows.ApprovalFlow,
        node(),
        history,
        {:approved, "answer"}
      )

      refute_received {:call_started, _}
    after
      stop_peer(replacement)
    end
  end

  defp commit_slow_call do
    owner = start_peer!(:renewal_owner)

    try do
      :ok = peer_call(owner, Application, :put_env, [:continuum, :task_lease_ttl_seconds, 1])
      :ok = peer_call(owner, Application, :put_env, [:continuum, :task_lease_renew_ms, 100])

      {:ok, run_id} =
        peer_call(owner, Engine, :start_run, [
          ClusterFlows.ApprovalFlow,
          node(),
          [journal: Journal.Postgres]
        ])

      assert {:ok, 1} =
               dispatch_until_claimed(owner, ActivityWorker.Dispatcher,
                 owner: "original",
                 ttl_seconds: 1
               )

      assert_receive {:call_started, body}, 5_000
      initial_expiry = Repo.get_by!(ActivityTask, run_id: run_id).lease_expires_at

      # Use the database clock to cross an observed lease deadline. The
      # other node's normal dispatch pass also sweeps expired activity tasks.
      wait_until(fn ->
        Repo.exists?(
          from(t in ActivityTask,
            where: t.run_id == ^run_id and t.lease_owner == "original",
            where: fragment("clock_timestamp() > ?", ^initial_expiry),
            where: t.lease_expires_at > fragment("clock_timestamp()")
          )
        )
      end)

      assert {:ok, 0} = ActivityWorker.Dispatcher.dispatch_once(owner: "competitor")
      send(body, {:finish, "answer"})
      wait_until(fn -> Repo.get_by!(ActivityTask, run_id: run_id).state == "completed" end)
      run_id
    after
      stop_peer(owner)
    end
  end
end
