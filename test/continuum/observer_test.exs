defmodule Continuum.ObserverTest do
  use Continuum.Test.DataCase, async: false

  defmodule SideEffectFlow do
    use Continuum.Workflow, version: 1

    def run(input) do
      Continuum.side_effect(fn -> {:ok, input.value} end)
    end
  end

  defmodule SignalFlow do
    use Continuum.Workflow, version: 1

    def run(_input) do
      await(signal(:approve))
    end
  end

  defmodule FailingFlow do
    use Continuum.Workflow, version: 1

    def run(_input), do: raise("workflow failed")
  end

  defmodule TimerFlow do
    use Continuum.Workflow, version: 1

    def run(_input) do
      timer(seconds(60))
      :done
    end
  end

  test "lists runs and decoded events from the configured instance repo" do
    {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 42})
    assert {:ok, %{state: :completed, result: {:ok, 42}}} = await_postgres(run_id)

    assert {:ok, page} = Continuum.Observer.list_runs(search: run_id, state: :completed)
    assert [%{run_id: ^run_id, state: :completed, result: {:ok, 42}}] = page.entries

    assert {:ok, run} = Continuum.Observer.get_run(run_id)
    assert run.workflow =~ "SideEffectFlow"
    assert run.input == %{value: 42}

    assert {:ok, %{entries: events, next_cursor: nil}} = Continuum.Observer.list_events(run_id)
    assert {:ok, %Continuum.Page{entries: ^events}} = Continuum.Observer.list_events(run_id)
    assert Enum.any?(events, &match?(%{type: :side_effect, payload: %{payload: {:ok, 42}}}, &1))
  end

  test "event inspection is keyset-paged, redacted, and bounded before decoding" do
    {:ok, run_id} = Continuum.Test.start_postgres(SideEffectFlow, %{value: 42})
    assert {:ok, %{state: :completed}} = await_postgres(run_id)

    now = DateTime.utc_now()

    for seq <- 1..3 do
      Repo.insert!(%Continuum.Schema.Event{
        run_id: run_id,
        seq: seq,
        event_type: "side_effect",
        payload: :erlang.term_to_binary(%{secret: "token-#{seq}", value: seq}),
        inserted_at: DateTime.add(now, seq, :microsecond)
      })
    end

    redactor = fn payload -> Map.replace(payload, :secret, "[REDACTED]") end

    assert {:ok, %{entries: first, next_cursor: 1}} =
             Continuum.Observer.list_events(run_id, limit: 2, redactor: redactor)

    assert Enum.map(first, & &1.seq) == [0, 1]
    assert List.last(first).payload.secret == "[REDACTED]"

    assert {:ok, %{entries: rest, next_cursor: nil}} =
             Continuum.Observer.list_events(run_id,
               after_seq: 1,
               limit: 10,
               max_payload_bytes: 8
             )

    assert Enum.map(rest, & &1.seq) == [2, 3]
    assert Enum.all?(rest, &match?(%{omitted: :payload_too_large}, &1.payload))

    rendered = Continuum.Observer.pretty(String.duplicate("x", 10_000), max_bytes: 100)
    assert byte_size(rendered) <= 103
    assert String.ends_with?(rendered, "…")
  end

  test "run inspection uses the Observer redactor and decode cap" do
    {:ok, run_id} =
      Continuum.Test.start_postgres(SideEffectFlow, %{
        secret: "token",
        value: String.duplicate("x", 100)
      })

    assert {:ok, %{state: :completed}} = await_postgres(run_id)

    redactor = fn
      %{secret: _secret} = payload -> Map.put(payload, :secret, "[REDACTED]")
      payload -> payload
    end

    assert {:ok, %{input: %{secret: "[REDACTED]"}}} =
             Continuum.Observer.get_run(run_id, redactor: redactor)

    assert {:ok, %{input: %{omitted: :payload_too_large, encoded_bytes: bytes}}} =
             Continuum.Observer.get_run(run_id, max_payload_bytes: 16)

    assert bytes > 16
  end

  test "runs-index topic receives coarse state updates" do
    Continuum.Test.reset_in_memory!()
    assert :ok = Continuum.Observer.subscribe_runs()

    {:ok, run_id} = Continuum.Test.start_synchronous(SideEffectFlow, %{value: 7})
    assert {:ok, %{state: :completed, result: {:ok, 7}}} = Continuum.await(run_id, 1_000)

    assert_receive {:run_state_changed, ^run_id, :running}
    assert_receive {:run_state_changed, ^run_id, :completed}
  end

  test "one notification per topic for each completed or failed run" do
    assert :ok = Continuum.Observer.subscribe_runs()

    for journal <- [Continuum.Runtime.Journal.InMemory, Continuum.Runtime.Journal.Postgres],
        {workflow, state} <- [{SideEffectFlow, :completed}, {FailingFlow, :failed}] do
      run_id = Ecto.UUID.generate()
      assert :ok = Continuum.Observer.subscribe_run(run_id)

      assert {:ok, ^run_id} =
               Continuum.start(workflow, %{value: 42}, run_id: run_id, journal: journal)

      assert_receive {:run_finished, ^run_id, ^state, payload}, 1_000
      assert_receive {:run_state_changed, ^run_id, ^state}, 1_000

      case state do
        :completed -> assert payload == {:ok, 42}
        :failed -> assert %Continuum.RunFailure{kind: :error} = payload
      end

      assert_eventually(fn -> Registry.lookup(Continuum.Runtime.Registry, run_id) == [] end)
      refute_received {:run_finished, ^run_id, _, _}
      refute_received {:run_state_changed, ^run_id, ^state}
    end
  end

  test "send_signal uses the observer instance and advances a suspended run" do
    {:ok, run_id} = Continuum.Test.start_postgres(SignalFlow, %{})

    assert_eventually(fn ->
      Repo.exists?(
        from(e in Continuum.Schema.Event,
          where: e.run_id == ^run_id and e.event_type == "signal_awaited"
        )
      )
    end)

    assert {:ok, payload} = Continuum.Observer.decode_signal_payload(~s({"ok":true}))
    assert :ok = Continuum.Observer.send_signal(run_id, "approve", payload)

    assert {:ok, %{state: :completed, result: %{"ok" => true}}} = await_postgres(run_id)
  end

  test "send_signal rejects unknown signal names without creating atoms" do
    assert {:error, {:unknown_signal, "definitely_unknown_signal_name"}} =
             Continuum.Observer.send_signal(
               Ecto.UUID.generate(),
               "definitely_unknown_signal_name",
               %{}
             )
  end

  test "cancel_run uses the observer instance" do
    {:ok, run_id} = Continuum.Test.start_postgres(TimerFlow, %{})

    assert {:error, :timeout} =
             Continuum.await(run_id, 20, journal: Continuum.Runtime.Journal.Postgres)

    assert :ok = Continuum.Observer.cancel_run(run_id)

    assert {:error, %{state: :cancelled, error: :cancelled}} =
             Continuum.await(run_id, 1_000, journal: Continuum.Runtime.Journal.Postgres)

    assert {:ok, %{entries: [%{run_id: ^run_id, state: :cancelled}]}} =
             Continuum.Observer.list_runs(state: :cancelled)

    assert {:ok, %{entries: []}} = Continuum.Observer.list_runs(state: :failed, search: run_id)
  end

  test "runs-index topic receives suspended updates for Postgres runs" do
    assert :ok = Continuum.Observer.subscribe_runs()

    {:ok, run_id} = Continuum.Test.start_postgres(TimerFlow, %{})
    wait_for_event(run_id, "timer_started")

    assert_receive {:run_state_changed, ^run_id, :running}
    assert_receive {:run_state_changed, ^run_id, :suspended}
  end

  test "exposes parent/child and continue_as_new lineage" do
    alias Continuum.Schema.Run

    parent = Ecto.UUID.generate()
    child = Ecto.UUID.generate()
    next = Ecto.UUID.generate()

    Repo.insert!(%Run{
      id: parent,
      workflow: "P",
      version_hash: "h",
      state: "running",
      input: :erlang.term_to_binary(%{})
    })

    Repo.insert!(%Run{
      id: child,
      workflow: "C",
      version_hash: "h",
      state: "completed",
      input: :erlang.term_to_binary(%{}),
      parent_run_id: parent,
      correlation_id: child,
      result: :erlang.term_to_binary({:continued, next})
    })

    Repo.insert!(%Run{
      id: next,
      workflow: "C",
      version_hash: "h",
      state: "completed",
      input: :erlang.term_to_binary(%{}),
      parent_run_id: parent,
      correlation_id: child,
      continued_from_run_id: child
    })

    assert {:ok, run} = Continuum.Observer.get_run(child)
    assert run.parent_run_id == parent
    assert run.correlation_id == child
    assert run.continued_from_run_id == nil

    assert Continuum.Observer.successor_run_id(child) == next
    assert Continuum.Observer.successor_run_id(next) == nil
  end

  defp await_postgres(run_id) do
    Continuum.await(run_id, 1_000, journal: Continuum.Runtime.Journal.Postgres)
  end

  defp assert_eventually(fun, attempts \\ 50)

  defp assert_eventually(fun, attempts) when attempts > 0 do
    if fun.() do
      :ok
    else
      Process.sleep(10)
      assert_eventually(fun, attempts - 1)
    end
  end

  defp assert_eventually(_fun, 0), do: flunk("condition did not become true")

  defp wait_for_event(run_id, event_type) do
    assert_eventually(fn ->
      Repo.exists?(
        from(e in Continuum.Schema.Event,
          where: e.run_id == ^run_id and e.event_type == ^event_type
        )
      )
    end)
  end
end
