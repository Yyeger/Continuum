defmodule Continuum.AwaitAnyTest do
  use ExUnit.Case, async: false

  alias Continuum.{Replay, Snapshot, Test}

  defmodule Choice do
    use Continuum.Workflow, signals: [paid: :integer, failed: :atom, go: :any]
    def run({names, ms}), do: await_any(names, timeout: ms)

    def run(:early) do
      await(signal(:go))
      {await_any([:paid, :failed]), await_any([:paid, :failed]), await(signal(:paid))}
    end
  end

  test "in-memory delivery keeps early messages in order and leaves the rest available" do
    {:ok, id} = Test.start_synchronous(Choice, :early)
    assert :ok = Continuum.signal(id, :failed, :retry)
    assert :ok = Continuum.signal(id, :paid, 2)
    assert :ok = Continuum.signal(id, :paid, 3)
    assert :ok = Continuum.signal(id, :go, nil)
    result = {{:failed, :retry}, {:paid, 2}, 3}
    assert {:ok, %{result: ^result}} = Continuum.await(id, 1_000)
    assert {:ok, ^result} = Test.replay(Choice, :early, Test.history(id))
  end

  test "the in-memory deadline expires without another signal and can also be advanced" do
    for ms <- [10, 60_000] do
      input = {[:failed, :paid], ms}
      {:ok, id} = Test.start_synchronous(Choice, input)

      if ms == 60_000 do
        wait_until_armed(id)
        assert :ok = Test.fire_timer(id)
      end

      assert {:ok, %{result: :timeout}} = Continuum.await(id, 1_000)
      assert [%{type: :signal_awaited}, %{type: :timer_fired}] = Test.history(id)
      assert {:ok, :timeout} = Test.replay(Choice, input, Test.history(id))
    end
  end

  test "candidate or deadline changes drift in both event and snapshot replay" do
    input = {[:paid, :failed], 60_000}
    {:ok, id} = Test.start_synchronous(Choice, input)
    assert :ok = Continuum.signal(id, :paid, 42)
    assert {:ok, %{result: {:paid, 42}}} = Continuum.await(id, 1_000)
    [wait, winner] = events = Test.history(id)
    assert {:error, :no_pending_timer} = Test.fire_timer(id)
    hash = Choice.__continuum_workflow__().version_hash
    {:ok, snapshot} = Snapshot.compact(id, hash, events)

    for changed <- [{[:paid], 60_000}, {[:paid, :failed], 1}] do
      for {history, opts} <- [{events, []}, {[], [snapshot: snapshot]}] do
        assert {:error, {:error, %Continuum.ReplayDriftError{}, _}} =
                 Replay.run(Choice, changed, history, opts)
      end
    end

    invalid = put_in(snapshot.steps_by_seq[0].result, {:go, 42})

    assert {:error, {:error, %Continuum.ReplayDriftError{}, _}} =
             Replay.run(Choice, input, [], snapshot: invalid)

    malformed = [wait, %{winner | name: :go}]

    assert {:error, {:error, %Continuum.ReplayDriftError{}, _}} =
             Replay.run(Choice, input, malformed)

    assert {:error, {:signal_winner_mismatch, _, _}} = Snapshot.compact(id, hash, malformed)
  end

  test "invalid waits fail before suspending and literal typos fail at compile time" do
    for input <- [{[], 10}, {[:failed, :failed], 5}, {["paid"], 4}, {[:typo], 1}, {[:paid], -1}] do
      assert {:error, {:error, %ArgumentError{}, _}} = Replay.run(Choice, input, [])
    end

    assert_raise CompileError, ~r/undeclared signal :typo/, fn ->
      Code.compile_string("""
      defmodule Continuum.BadChoice#{System.unique_integer([:positive])} do
        use Continuum.Workflow, signals: [paid: :integer]
        def run(_), do: await_any([:paid, :typo])
      end
      """)
    end
  end

  defp wait_until_armed(id) do
    assert Enum.any?(1..100, fn _ ->
             Process.sleep(5)
             match?([%{type: :signal_awaited}], Test.history(id))
           end)
  end
end
