defmodule Continuum.ReplayTest do
  @moduledoc """
  End-to-end replay tests against the in-memory journal.

  Each test starts a workflow, drives it through some signals, kills the
  workflow process, and asserts that loading the journal and re-running the
  workflow takes the same branches and arrives at the same final state.
  """

  use ExUnit.Case, async: false

  alias Continuum.Runtime.Journal.InMemory

  defmodule LegacyCaller do
    def run({module, fun, args}), do: apply(module, fun, args)
  end

  test "read-only replay rejects live API calls even when the compiler never saw them" do
    opts = [instance: :unregistered]
    now = DateTime.utc_now()
    instance = Continuum.Runtime.Instance.default()

    for call <- [
          {Continuum.Multi, :signal, [Ecto.Multi.new(), :notify, "id", :paid, 1, opts]},
          {Continuum.Multi, :transaction, [Ecto.Multi.new(), :unregistered]},
          {Continuum, :children, [[name: :unregistered]]},
          {Continuum, :start, [LegacyCaller, nil, opts]},
          {Continuum, :cancel, ["id", opts]},
          {Continuum, :signal, ["id", :go, nil, opts]},
          {Continuum, :signal_unique, ["id", :go, nil, "key", opts]},
          {Continuum, :set_attributes, ["id", %{}, opts]},
          {Continuum, :get_run, ["id", opts]},
          {Continuum, :query, ["id", :status, opts]},
          {Continuum, :schedule_at, [LegacyCaller, nil, now, opts]},
          {Continuum.Schedules, :cancel, ["id", opts]},
          {Continuum.Schedules, :pause_recurring, ["id", opts]},
          {Continuum.Schedules, :backfill, ["id", now, now, opts]},
          {Continuum.ActivityOperations, :get, ["id", opts]},
          {Continuum.ActivityOperations, :classify, ["id", :retryable, opts]},
          {Continuum.ActivityOperations, :dead_letter, ["id", opts]},
          {Continuum.ActivityOperations, :retry, ["id", opts]},
          {Continuum.Health, :repair, [:wake, "id", opts]},
          {Continuum.Observer, :repair_health, [:wake, "id", opts]},
          {Continuum.Pruner, :execute, [%{run_ids: []}, opts]},
          {Continuum.Partitions, :ensure, [opts]},
          {Continuum.VersionRegistry, :ensure_registered, [LegacyCaller, instance]},
          {Continuum.VersionRegistry, :resolve, [LegacyCaller, "hash", instance]},
          {Continuum.VersionRegistry, :upsert_instance, [instance, []]},
          {Continuum.Replay, :run, [LegacyCaller, nil, [], [journal: InMemory]]}
        ] do
      assert {:error, {:error, %Continuum.ReadOnlyJournalError{run_id: "outer"}, _}} =
               Continuum.Replay.run(LegacyCaller, call, [], run_id: "outer")
    end
  end

  describe "happy-path execution + replay" do
    defmodule TwoStepFlow do
      use Continuum.Workflow, version: 1

      def run(input) do
        n = Continuum.side_effect(fn -> input.seed * 2 end)
        m = Continuum.side_effect(fn -> n + 1 end)
        {:ok, m}
      end
    end

    test "executes synchronously via side_effect chain" do
      {:ok, run_id} = Continuum.start(TwoStepFlow, %{seed: 5})
      assert {:ok, %{state: :completed, result: {:ok, 11}}} = Continuum.await(run_id, 1_000)
    end

    test "replaying the same history produces the same result" do
      {:ok, run_id} = Continuum.start(TwoStepFlow, %{seed: 5})
      {:ok, _} = Continuum.await(run_id, 1_000)

      events = InMemory.load(Continuum.Runtime.Instance.default(), run_id)
      assert [_, _] = events
      assert Enum.all?(events, &(&1.type == :side_effect))
      assert Enum.all?(events, &(is_tuple(&1.command_id) and tuple_size(&1.command_id) >= 5))
      assert Enum.uniq_by(events, & &1.command_id) == events

      # Manually replay against a fresh context.
      ctx = %Continuum.Runtime.Context{
        run_id: "replay-test",
        history: events,
        cursor: 0,
        workflow_module: TwoStepFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        result = TwoStepFlow.run(%{seed: 5})
        assert result == {:ok, 11}
      after
        Continuum.Runtime.Context.clear()
      end
    end

    test "replaying a side_effect does NOT invoke the producer again" do
      events = [
        %{type: :side_effect, kind: :user, payload: 42, seq: 0}
      ]

      ctx = %Continuum.Runtime.Context{
        run_id: "isolated-replay",
        history: events,
        cursor: 0,
        workflow_module: TwoStepFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        # Producer would crash if called — proving replay returned the journaled value.
        producer = fn -> raise "producer must not run on replay" end
        assert 42 == Continuum.Runtime.Effect.run({:side_effect, :user}, producer)
      after
        Continuum.Runtime.Context.clear()
      end
    end

    test "producer identity survives recompilation that shifts anonymous fn indexes" do
      module = Continuum.ReplayTest.FingerprintProbe

      compile_probe = fn extra ->
        previous = Code.compiler_options()
        Code.compiler_options(ignore_module_conflict: true)

        try do
          Code.compile_string("""
          defmodule #{inspect(module)} do
            #{extra}
            def producer, do: fn -> 42 end
          end
          """)
        after
          Code.compiler_options(previous)
        end
      end

      # Journal through the v1 producer (no preceding fns in the module).
      compile_probe.("")
      run_id = "fingerprint-stability-#{System.unique_integer([:positive])}"
      instance = Continuum.Runtime.Instance.default()
      :ok = InMemory.start_run(instance, run_id, TwoStepFlow, %{})

      ctx = %Continuum.Runtime.Context{
        run_id: run_id,
        history: [],
        cursor: 0,
        workflow_module: TwoStepFlow,
        lease_token: nil,
        instance: instance,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        assert 42 ==
                 Continuum.Runtime.Effect.run({:side_effect, :user}, apply(module, :producer, []))
      after
        Continuum.Runtime.Context.clear()
      end

      history = InMemory.load(instance, run_id)
      assert [%{type: :side_effect, payload: 42}] = history

      # An unrelated fn added *before* the producer shifts the anonymous fn's
      # generated name/index/uniq — replay must still match the journaled
      # command identity instead of drifting.
      compile_probe.("def unrelated, do: fn -> :added_earlier end")

      replay_ctx = %Continuum.Runtime.Context{
        run_id: run_id,
        history: history,
        cursor: 0,
        workflow_module: TwoStepFlow,
        lease_token: nil,
        instance: Continuum.Runtime.Instance.default(),
        journal: InMemory
      }

      Continuum.Runtime.Context.put(replay_ctx)

      try do
        assert 42 ==
                 Continuum.Runtime.Effect.run({:side_effect, :user}, apply(module, :producer, []))
      after
        Continuum.Runtime.Context.clear()
      end
    end
  end

  describe "signal-driven branching" do
    defmodule SignalBranchFlow do
      use Continuum.Workflow, version: 1

      def run(_input) do
        case await(signal(:decision)) do
          :go -> {:ok, :went}
          :stop -> {:error, :stopped}
        end
      end
    end

    test "an :approved signal drives the workflow to :went" do
      {:ok, run_id} = Continuum.start(SignalBranchFlow, %{})
      :ok = Continuum.signal(run_id, :decision, :go)
      assert {:ok, %{state: :completed, result: {:ok, :went}}} = Continuum.await(run_id, 1_000)
    end

    test "a :rejected signal drives the workflow to :stopped" do
      {:ok, run_id} = Continuum.start(SignalBranchFlow, %{})
      :ok = Continuum.signal(run_id, :decision, :stop)

      assert {:ok, %{state: :completed, result: {:error, :stopped}}} =
               Continuum.await(run_id, 1_000)
    end

    test "replaying a pending signal_awaited offline suspends instead of querying Postgres" do
      # A golden history can legitimately end at a pending await; replaying it
      # against the in-memory journal must suspend rather than reach for the
      # durable signal mailbox the context never configured.
      history = [%{type: :signal_awaited, name: :decision, opts: [], command_id: nil, seq: 0}]

      assert {:suspended, {:awaiting_signal, :decision}} =
               Continuum.Test.replay(SignalBranchFlow, %{}, history)
    end
  end

  describe "child and continuation replay validation" do
    defmodule ChildLeafFlow do
      use Continuum.Workflow, version: 1

      def run(_input), do: {:ok, :leaf}
    end

    defmodule OtherLeafFlow do
      use Continuum.Workflow, version: 1

      def run(_input), do: {:ok, :other}
    end

    defmodule ChildReplayFlow do
      use Continuum.Workflow, version: 1

      def run(input) do
        ref = start_child(ChildLeafFlow, input.child_input)
        await_child(ref)
      end
    end

    defmodule OtherChildReplayFlow do
      use Continuum.Workflow, version: 1

      def run(input) do
        ref = start_child(OtherLeafFlow, input.child_input)
        await_child(ref)
      end
    end

    defmodule ContinueReplayFlow do
      use Continuum.Workflow, version: 1

      def run(input) do
        continue_as_new(%{n: input.n + 1})
      end
    end

    test "child_started replays when the commanded workflow and input match" do
      input = %{child_input: %{id: 1}}

      assert {:ok, {:ok, :leaf}} =
               Continuum.Test.replay(
                 ChildReplayFlow,
                 input,
                 child_history(ChildLeafFlow, %{id: 1})
               )
    end

    test "raises ReplayDriftError when the commanded child workflow changed" do
      input = %{child_input: %{id: 1}}
      history = child_history(ChildLeafFlow, %{id: 1})

      assert {:error, {:error, %Continuum.ReplayDriftError{}, _stacktrace}} =
               Continuum.Test.replay(OtherChildReplayFlow, input, history)
    end

    test "raises ReplayDriftError when the commanded child input changed" do
      history = child_history(ChildLeafFlow, %{id: 1})

      assert {:error, {:error, %Continuum.ReplayDriftError{}, _stacktrace}} =
               Continuum.Test.replay(ChildReplayFlow, %{child_input: %{id: 2}}, history)
    end

    test "snapshot replay of a child_started step validates the commanded input" do
      input = %{child_input: %{id: 1}}
      {snapshot, tail} = child_snapshot(ChildReplayFlow, %{id: 1})

      assert {:ok, {:ok, :leaf}} =
               Continuum.Test.replay(ChildReplayFlow, input, tail, snapshot: snapshot)

      assert {:error, {:error, %Continuum.ReplayDriftError{}, _stacktrace}} =
               Continuum.Test.replay(ChildReplayFlow, %{child_input: %{id: 2}}, tail,
                 snapshot: snapshot
               )
    end

    test "continue_as_new replays when the commanded next input matches" do
      assert {:continued, "next-run-1"} =
               Continuum.Test.replay(ContinueReplayFlow, %{n: 1}, continue_history(%{n: 2}))
    end

    test "raises ReplayDriftError when the commanded continuation input changed" do
      history = continue_history(%{n: 2})

      assert {:error, {:error, %Continuum.ReplayDriftError{}, _stacktrace}} =
               Continuum.Test.replay(ContinueReplayFlow, %{n: 5}, history)
    end

    test "snapshot replay of a continue_as_new step validates the commanded next input" do
      snapshot = continue_snapshot(ContinueReplayFlow, %{n: 2})

      assert {:continued, "next-run-1"} =
               Continuum.Test.replay(ContinueReplayFlow, %{n: 1}, [], snapshot: snapshot)

      assert {:error, {:error, %Continuum.ReplayDriftError{}, _stacktrace}} =
               Continuum.Test.replay(ContinueReplayFlow, %{n: 5}, [], snapshot: snapshot)
    end

    test "snapshot compaction carries the journaled input hashes into the compacted steps" do
      child_event = %{
        type: :child_started,
        child_run_id: "child-run-1",
        workflow: ChildLeafFlow,
        input_hash: hash_term(%{id: 1}),
        command_id: {:start_child, :test, 0},
        seq: 0
      }

      continue_event = %{
        type: :run_continued_as_new,
        next_run_id: "next-run-1",
        next_input_hash: hash_term(%{n: 2}),
        command_id: {:continue_as_new, :test, 0},
        seq: 1
      }

      {:ok, snapshot} =
        Continuum.Snapshot.compact("hash-carry", <<0::256>>, [child_event, continue_event])

      assert %{input_hash: hash} = snapshot.steps_by_seq[0]
      assert hash == hash_term(%{id: 1})

      assert %{next_input_hash: next_hash} = snapshot.steps_by_seq[1]
      assert next_hash == hash_term(%{n: 2})
    end

    defp child_history(workflow, child_input) do
      [
        %{
          type: :child_started,
          child_run_id: "child-run-1",
          workflow: workflow,
          input_hash: hash_term(child_input),
          command_id: nil,
          seq: 0
        },
        child_completed_event()
      ]
    end

    defp child_completed_event do
      %{
        type: :child_completed,
        child_run_id: "child-run-1",
        result: {:ok, :leaf},
        command_id: nil,
        seq: 1
      }
    end

    defp child_snapshot(workflow_module, child_input) do
      step = %{
        effect_type: :start_child,
        command_id: nil,
        shape: ChildLeafFlow,
        result: "child-run-1",
        advance_by: 1,
        input_hash: hash_term(child_input)
      }

      snapshot = %Continuum.Snapshot{
        run_id: "child-snapshot",
        through_seq: 0,
        version_hash: workflow_module.__continuum_workflow__().version_hash,
        steps_by_seq: %{0 => step},
        taken_at: DateTime.utc_now()
      }

      {snapshot, [child_completed_event()]}
    end

    defp continue_history(next_input) do
      [
        %{
          type: :run_continued_as_new,
          next_run_id: "next-run-1",
          next_input_hash: hash_term(next_input),
          command_id: nil,
          seq: 0
        }
      ]
    end

    defp continue_snapshot(workflow_module, next_input) do
      step = %{
        effect_type: :continue_as_new,
        command_id: nil,
        shape: :continue_as_new,
        result: "next-run-1",
        advance_by: 1,
        next_input_hash: hash_term(next_input)
      }

      %Continuum.Snapshot{
        run_id: "continue-snapshot",
        through_seq: 0,
        version_hash: workflow_module.__continuum_workflow__().version_hash,
        steps_by_seq: %{0 => step},
        taken_at: DateTime.utc_now()
      }
    end

    # Mirrors the private hash in `Continuum.Runtime.Effect` — also a
    # regression lock on the hashing algorithm itself: journaled hashes must
    # keep validating after library upgrades.
    defp hash_term(term) do
      term
      |> :erlang.term_to_binary([:deterministic])
      |> then(&:crypto.hash(:sha256, &1))
      |> Base.encode16(case: :lower)
    end
  end

  describe "replay drift detection" do
    defmodule DriftActivity do
      def run(value), do: {:ok, value}
    end

    defmodule DriftFlow do
      use Continuum.Workflow, version: 1

      def run(_input) do
        Continuum.side_effect(fn -> :first end)
      end
    end

    defmodule ActivityDriftFlow do
      use Continuum.Workflow, version: 1

      def run(input) do
        activity(DriftActivity.run(input.value))
      end
    end

    defmodule BuiltinCommandSourceFlow do
      use Continuum.Workflow, version: 1

      def run(_input) do
        Continuum.now()
      end
    end

    defmodule BuiltinCommandChangedFlow do
      use Continuum.Workflow, version: 1

      def run(_input) do
        Continuum.now()
      end
    end

    defmodule CommandIdSourceFlow do
      use Continuum.Workflow, version: 1

      def run(_input) do
        Continuum.side_effect(fn -> :original end)
      end
    end

    defmodule CommandIdChangedFlow do
      use Continuum.Workflow, version: 1

      def run(_input) do
        Continuum.side_effect(fn -> :changed end)
      end
    end

    defmodule SnapshotPrefixFlow do
      use Continuum.Workflow, version: 1

      def run(input) do
        first = Continuum.side_effect(fn -> input.seed * 2 end)
        Continuum.side_effect(fn -> first + 1 end)
      end
    end

    test "raises ReplayDriftError when journaled type doesn't match the requested effect" do
      # Forge a journal where the first event is a signal — but the workflow
      # asks for a side_effect. This simulates an incompatible code change.
      events = [%{type: :signal_received, name: :foo, payload: :bar, seq: 0}]

      ctx = %Continuum.Runtime.Context{
        run_id: "drift",
        history: events,
        cursor: 0,
        workflow_module: DriftFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        assert_raise Continuum.ReplayDriftError, fn ->
          DriftFlow.run(%{})
        end
      after
        Continuum.Runtime.Context.clear()
      end
    end

    test "raises ReplayDriftError when scheduled activity is followed by an unexpected event" do
      events = [
        %{
          type: :activity_scheduled,
          task_id: "task-1",
          mfa: {DriftActivity, :run, [1]},
          seq: 0
        },
        %{type: :timer_fired, timer_id: "timer-1", seq: 1}
      ]

      ctx = %Continuum.Runtime.Context{
        run_id: "activity-drift",
        history: events,
        cursor: 0,
        workflow_module: ActivityDriftFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        assert_raise Continuum.ReplayDriftError, fn ->
          ActivityDriftFlow.run(%{value: 1})
        end
      after
        Continuum.Runtime.Context.clear()
      end
    end

    test "raises ReplayDriftError when command identity changes but event shape still matches" do
      {:ok, run_id} = Continuum.start(CommandIdSourceFlow, %{})
      {:ok, _} = Continuum.await(run_id, 1_000)
      events = InMemory.load(Continuum.Runtime.Instance.default(), run_id)

      ctx = %Continuum.Runtime.Context{
        run_id: "command-id-drift",
        history: events,
        cursor: 0,
        workflow_module: CommandIdChangedFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        assert_raise Continuum.ReplayDriftError, fn ->
          CommandIdChangedFlow.run(%{})
        end
      after
        Continuum.Runtime.Context.clear()
      end
    end

    test "raises ReplayDriftError when builtin primitive command identity changes" do
      {:ok, run_id} = Continuum.start(BuiltinCommandSourceFlow, %{})
      {:ok, _} = Continuum.await(run_id, 1_000)
      events = InMemory.load(Continuum.Runtime.Instance.default(), run_id)

      assert [%{type: :side_effect, kind: :now, command_id: command_id}] = events

      assert {:side_effect, BuiltinCommandSourceFlow, {:run, 1}, _line, _shape_hash, 0} =
               command_id

      ctx = %Continuum.Runtime.Context{
        run_id: "builtin-command-id-drift",
        history: events,
        cursor: 0,
        workflow_module: BuiltinCommandChangedFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        assert_raise Continuum.ReplayDriftError, fn ->
          BuiltinCommandChangedFlow.run(%{})
        end
      after
        Continuum.Runtime.Context.clear()
      end
    end

    test "raises ReplayDriftError after a compacted snapshot prefix" do
      {:ok, run_id} = Continuum.start(SnapshotPrefixFlow, %{seed: 5})
      {:ok, _} = Continuum.await(run_id, 1_000)
      [first_event, _second_event] = InMemory.load(Continuum.Runtime.Instance.default(), run_id)

      {:ok, snapshot} =
        Continuum.Snapshot.compact(
          "snapshot-drift",
          SnapshotPrefixFlow.__continuum_workflow__().version_hash,
          [first_event]
        )

      ctx = %Continuum.Runtime.Context{
        run_id: "snapshot-drift",
        history: [%{type: :signal_received, name: :oops, payload: :bad, seq: 1}],
        history_offset: 1,
        snapshot_steps: snapshot.steps_by_seq,
        cursor: 0,
        workflow_module: SnapshotPrefixFlow,
        lease_token: nil,
        journal: InMemory
      }

      Continuum.Runtime.Context.put(ctx)

      try do
        assert_raise Continuum.ReplayDriftError, fn ->
          SnapshotPrefixFlow.run(%{seed: 5})
        end
      after
        Continuum.Runtime.Context.clear()
      end
    end
  end
end
