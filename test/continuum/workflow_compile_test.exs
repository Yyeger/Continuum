defmodule Continuum.WorkflowCompileTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO

  describe "compile-time determinism enforcement" do
    test "a clean workflow compiles" do
      defmodule CleanFlow do
        use Continuum.Workflow, version: 1

        def run(_input) do
          :ok
        end
      end

      assert function_exported?(CleanFlow, :__continuum_workflow__, 0)
      meta = CleanFlow.__continuum_workflow__()
      assert meta.module == CleanFlow
      assert meta.version == 1
      assert meta.snapshot_threshold == nil
      assert is_binary(meta.version_hash)
      assert byte_size(meta.version_hash) == 64
      assert meta.entrypoint == CleanFlow.__continuum_entrypoint__()
      assert meta.entrypoint != CleanFlow
      assert function_exported?(meta.entrypoint, :run, 1)

      generated_meta = meta.entrypoint.__continuum_workflow__()
      assert generated_meta.module == CleanFlow
      assert generated_meta.entrypoint == meta.entrypoint
      assert generated_meta.version_hash == meta.version_hash
      refute function_exported?(CleanFlow, :child_spec, 1)
    end

    test "snapshot_threshold is stored in workflow metadata" do
      defmodule SnapshotThresholdFlow do
        use Continuum.Workflow, version: 1, snapshot_threshold: 500

        def run(_input), do: :ok
      end

      assert SnapshotThresholdFlow.__continuum_workflow__().snapshot_threshold == 500
    end

    test "patched call sites are stored in workflow metadata" do
      defmodule PatchSiteFlow do
        use Continuum.Workflow, version: 1

        def run(_input) do
          if Continuum.patched?(:audit_site), do: :new, else: :old
        end
      end

      assert [
               %{
                 name: :audit_site,
                 command_id: command_id,
                 file: file,
                 line: line
               }
             ] = PatchSiteFlow.__continuum_workflow__().patch_sites

      assert is_tuple(command_id)
      assert file =~ "workflow_compile_test.exs"
      assert is_integer(line)
      assert PatchSiteFlow.__continuum_entrypoint__().__continuum_workflow__().patch_sites != []
    end

    test "invalid snapshot_threshold refuses to compile" do
      assert_raise ArgumentError, ~r/expected :snapshot_threshold/, fn ->
        defmodule BadSnapshotThresholdFlow do
          use Continuum.Workflow, version: 1, snapshot_threshold: 0

          def run(_input), do: :ok
        end
      end
    end

    test "a workflow that calls DateTime.utc_now refuses to compile" do
      assert_raise CompileError, ~r/Continuum.now\/0/, fn ->
        defmodule BadFlow1 do
          use Continuum.Workflow, version: 1

          def run(_input) do
            DateTime.utc_now()
          end
        end
      end
    end

    test "random Enum calls refuse to compile in every supported syntax" do
      cases = [
        {"QualifiedRandom", "Enum.random(input)"},
        {"QualifiedTakeRandom", "Enum.take_random(input, 1)"},
        {"QualifiedShuffle", "Enum.shuffle(input)"},
        {"AliasedRandom", "alias Enum, as: E\nE.random(input)"},
        {"CapturedRandom", "picker = &Enum.random/1\npicker.(input)"},
        {"PipedRandom", "input |> Enum.random()"}
      ]

      for {suffix, expression} <- cases do
        assert_raise CompileError, ~r/Continuum.random\/0/, fn ->
          compile_workflow(suffix, """
          def run(input) do
            #{expression}
          end
          """)
        end
      end
    end

    test "a workflow that calls :ets.lookup refuses to compile" do
      assert_raise CompileError, ~r/ETS bypasses the journal/, fn ->
        defmodule BadFlow2 do
          use Continuum.Workflow, version: 1

          def run(_input) do
            :ets.lookup(:foo, :bar)
          end
        end
      end
    end

    test "a workflow that calls Logger.info refuses to compile" do
      assert_raise CompileError, ~r/Continuum\.log\(:info, message\)/, fn ->
        defmodule BadLoggerFlow do
          use Continuum.Workflow, version: 1
          require Logger

          def run(_input) do
            Logger.info("charging")
          end
        end
      end
    end

    test "a workflow that calls Logger.bare_log refuses to compile" do
      assert_raise CompileError, ~r/Continuum\.log\(level, message\)/, fn ->
        defmodule BadBareLogFlow do
          use Continuum.Workflow, version: 1

          def run(_input) do
            Logger.bare_log(:warning, "charging")
          end
        end
      end
    end

    test "a workflow that uses :rand.uniform refuses to compile" do
      assert_raise CompileError, ~r/Continuum.random\/0/, fn ->
        defmodule BadFlow3 do
          use Continuum.Workflow, version: 1

          def run(_input) do
            :rand.uniform()
          end
        end
      end
    end

    test "runtime lifecycle operations and live reads refuse to compile" do
      for call <- [
            "Continuum.children()",
            "Continuum.drain(instance: :billing)",
            "Continuum.readiness()",
            "Continuum.ready?()",
            "Continuum.drained?()",
            "Continuum.list_runs()",
            "alias Continuum, as: C\nimport C, only: [drain: 0]\ndrain()",
            "import Continuum, only: [drain: 0]\n(&drain/0).()",
            "import Continuum.Schedules, only: [pause_recurring: 1]\npause_recurring(1)",
            "import Continuum.Query, only: [list: 0]\nlist()",
            "import Continuum.ActivityOperations, only: [classify: 3]\nclassify(\"id\", :retryable, [])",
            ~s|Continuum.ActivityOperations.dead_letter("id")|,
            ~s|Continuum.ActivityOperations.retry("id")|,
            ~s|Continuum.Health.repair(:wake, "id")|,
            ~s|Continuum.Observer.repair_health(:wake, "id")|,
            "Continuum.Pruner.execute(%{}, [])",
            "Continuum.Partitions.ensure()",
            "Continuum.VersionRegistry.ensure_registered(MyFlow)",
            "Continuum.Multi.enqueue(Ecto.Multi.new(), :flow, MyFlow, nil)",
            ~s|Continuum.get_run("id")|
          ] do
        assert_raise CompileError, ~r/Determinism violation/, fn ->
          compile_workflow("Runtime", "def run(_) do\n#{call}\nend")
        end
      end
    end

    test "a workflow that calls Continuum.signal refuses to compile" do
      assert_raise CompileError, ~r/signal\/3 is a side effect/, fn ->
        defmodule BadFlow4 do
          use Continuum.Workflow, version: 1

          def run(%{child_id: id}) do
            Continuum.signal(id, :parent_done, :ok)
          end
        end
      end
    end

    test "a workflow that calls apply/3 refuses to compile" do
      assert_raise CompileError, ~r/dynamic dispatch forbidden/, fn ->
        defmodule BadApplyFlow do
          use Continuum.Workflow, version: 1

          def run(_input) do
            apply(DateTime, :utc_now, [])
          end
        end
      end
    end

    test "a workflow that calls spawn/1 refuses to compile" do
      assert_raise CompileError, ~r/spawn forbidden/, fn ->
        defmodule BadSpawnFlow do
          use Continuum.Workflow, version: 1

          def run(_input) do
            spawn(fn -> :ok end)
          end
        end
      end
    end

    test "a workflow that calls send(self(), ...) refuses to compile" do
      assert_raise CompileError, ~r/send messages outside the workflow/, fn ->
        defmodule BadSendFlow do
          use Continuum.Workflow, version: 1

          def run(_input) do
            send(self(), :tick)
          end
        end
      end
    end

    test "a workflow that reads node identity in a guard refuses to compile" do
      assert_raise CompileError, ~r/cluster topology is non-deterministic/, fn ->
        compile_workflow("GuardNode", """
        def run(input) when node() == :nonode@nohost, do: {:ok, input}
        """)
      end
    end

    test "a Continuum.Pure helper that reads process identity in a guard refuses to compile" do
      assert_raise CompileError, ~r/pid identity is non-deterministic/, fn ->
        defmodule GuardedPureHelper do
          use Continuum.Pure

          def same_process?(pid) when self() == pid, do: true
          def same_process?(_pid), do: false
        end
      end
    end

    test "a workflow that uses the process dictionary through a private helper refuses to compile" do
      assert_raise CompileError, ~r/process dictionary is not durable/, fn ->
        compile_workflow("ProcessDictionaryHelper", """
        def run(input), do: remember(input)
        defp remember(input), do: Process.put(:workflow_input, input)
        """)
      end
    end

    test "a workflow that imports a process dictionary function refuses to compile" do
      assert_raise CompileError, ~r/process dictionary is not durable/, fn ->
        compile_workflow("ImportedProcessDictionary", """
        import Process, only: [get: 1]
        def run(_input), do: get(:workflow_input)
        """)
      end
    end

    test "a workflow that aliases Process refuses to compile" do
      assert_raise CompileError, ~r/process-local state is non-deterministic/, fn ->
        compile_workflow("AliasedProcessInspection", """
        alias Process, as: P
        def run(pid), do: P.info(pid)
        """)
      end
    end

    test "deterministic workflow guards still compile" do
      compile_workflow("DeterministicGuard", """
      def run(input) when is_integer(input), do: {:ok, input}
      def run(_input), do: {:error, :not_an_integer}
      """)
    end

    test "a workflow with a receive block refuses to compile" do
      assert_raise CompileError, ~r/receive blocks bypass the journal/, fn ->
        defmodule BadReceiveFlow do
          use Continuum.Workflow, version: 1

          def run(_input) do
            receive do
              :go -> :ok
            after
              1_000 -> :timeout
            end
          end
        end
      end
    end

    test "a bare utc_now() behind a module-level import refuses to compile" do
      assert_raise CompileError, ~r/Continuum.now\/0/, fn ->
        defmodule BadImportFlow do
          use Continuum.Workflow, version: 1
          import DateTime

          def run(_input) do
            utc_now()
          end
        end
      end
    end

    test "an aliased DateTime (alias ... as: D) refuses to compile" do
      assert_raise CompileError, ~r/Continuum.now\/0/, fn ->
        defmodule BadAliasedFlow do
          use Continuum.Workflow, version: 1
          alias DateTime, as: D

          def run(_input) do
            D.utc_now()
          end
        end
      end
    end

    test "a user module aliased as DateTime compiles (no false positive)" do
      defmodule Legacy.DateTime do
        use Continuum.Pure

        def utc_now, do: :fake_legacy_time
      end

      defmodule LegacyAliasFlow do
        use Continuum.Workflow, version: 1
        alias Continuum.WorkflowCompileTest.Legacy.DateTime

        def run(_input) do
          {:ok, DateTime.utc_now()}
        end
      end

      assert function_exported?(LegacyAliasFlow, :__continuum_workflow__, 0)
    end

    test "a dynamic-receiver call (m.f()) in workflow code warns" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule DynamicReceiverFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              m = input.handler
              m.handle(input.seed)
              {:ok, input.seed}
            end
          end
        end)

      assert warning =~ "dynamic-receiver call"
      assert warning =~ "m.handle/1"
    end

    test "a catch arm in a Continuum.Pure helper warns" do
      output =
        capture_io(:standard_error, fn ->
          defmodule CatchyPureHelper do
            use Continuum.Pure

            def guarded(fun) do
              # credo:disable-for-next-line Credo.Check.Readability.PreferImplicitTry
              try do
                fun.()
              catch
                _, _ -> :swallowed
              end
            end
          end
        end)

      assert output =~ "uses a `catch` arm"
    end

    test "a piped banned call (x |> send(...)) refuses to compile" do
      assert_raise CompileError, ~r/send/, fn ->
        defmodule PipedSendFlow do
          use Continuum.Workflow, version: 1

          def run(input) do
            self() |> send(input.msg)
            {:ok, :sent}
          end
        end
      end
    end

    test "a piped trusted call still compiles" do
      defmodule PipedTrustedFlow do
        use Continuum.Workflow, version: 1

        def run(input) do
          {:ok, input.items |> Enum.map(&(&1 * 2)) |> Enum.sum()}
        end
      end

      assert function_exported?(PipedTrustedFlow, :__continuum_workflow__, 0)
    end

    test "a chained dynamic receiver (input.mod.fun(x)) warns" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule ChainedDynamicFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              {:ok, input.handler.apply_rules(input.seed)}
            end
          end
        end)

      assert warning =~ "dynamic-receiver call"
      assert warning =~ "input.handler.apply_rules/1"
    end

    test "a capture of a dynamic module (&m.f/1) warns" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule DynamicCaptureFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              m = input.mod
              {:ok, Enum.map(input.items, &m.transform/1)}
            end
          end
        end)

      assert warning =~ "dynamic-receiver call"
      assert warning =~ "m.transform/1"
    end

    test "plain field access (input.seed) does not warn as dynamic dispatch" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule FieldAccessFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              {:ok, input.seed}
            end
          end
        end)

      refute warning =~ "dynamic-receiver call"
    end

    test "a dynamic function invocation (input.handler.()) warns" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule DynamicInvokeFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              input.handler.()
              {:ok, input.seed}
            end
          end
        end)

      assert warning =~ "dynamic function invocation"
      assert warning =~ "input.handler.()"
    end

    test "an inline fn invocation ((fn -> end).()) does not warn" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule InlineFnInvokeFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              double = (fn x -> x * 2 end).(input.seed)
              {:ok, double}
            end
          end
        end)

      refute warning =~ "dynamic function invocation"
    end

    test "a bare local closure invocation (validate.()) does not warn" do
      warning =
        capture_io(:standard_error, fn ->
          defmodule LocalClosureFlow do
            use Continuum.Workflow, version: 1

            def run(input) do
              validate = fn x -> x > 0 end
              {:ok, validate.(input.seed)}
            end
          end
        end)

      refute warning =~ "dynamic function invocation"
    end

    test "await child shorthand requires Mod.run(input)" do
      assert_raise ArgumentError, ~r/await child Mod\.run\(input\)/, fn ->
        compile_workflow("BadAwaitChildFun", """
        def run(input) do
          await child OtherFlow.other(input)
        end
        """)
      end

      assert_raise ArgumentError, ~r/await child Mod\.run\(input\)/, fn ->
        compile_workflow("BadAwaitChildArity", """
        def run(input) do
          await child OtherFlow.run(input, :extra)
        end
        """)
      end
    end
  end

  describe "version hash stability" do
    test "AST hash matches across compilations of identical source" do
      hash_a =
        compile_and_get_hash("HashTestA", """
        def run(input) do
          {:ok, input}
        end
        """)

      hash_b =
        compile_and_get_hash("HashTestB", """
        def run(input) do
          {:ok, input}
        end
        """)

      assert hash_a == hash_b
    end

    test "AST hash differs when the body changes" do
      hash_a =
        compile_and_get_hash("HashTestC", """
        def run(input) do
          {:ok, input}
        end
        """)

      hash_b =
        compile_and_get_hash("HashTestD", """
        def run(input) do
          {:error, input}
        end
        """)

      assert hash_a != hash_b
    end
  end

  describe "helper-module trust warnings" do
    test "warns when workflow code calls an unmarked helper module" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            compile_helper_workflow("UntrustedHelper", "def classify(input), do: input", """
            def run(input) do
              Helper.classify(input)
            end
            """)
          end)

        assert output =~ "Continuum cannot determine whether"
        assert output =~ ".Helper is deterministic"
        assert output =~ "use Continuum.Pure"
        assert output =~ "activity/2"
        assert output =~ "trusted_modules"
      end)
    end

    test "raises when untrusted helper severity is configured as error" do
      with_continuum_env([untrusted_call_severity: :error, trusted_modules: []], fn ->
        assert_raise CompileError, ~r/cannot determine whether/, fn ->
          compile_helper_workflow("UntrustedHelperError", "def classify(input), do: input", """
          def run(input) do
            Helper.classify(input)
          end
          """)
        end
      end)
    end

    test "does not warn for helpers marked with Continuum.Pure" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            compile_helper_workflow(
              "PureHelper",
              "use Continuum.Pure\n  def classify(input), do: input",
              """
              def run(input) do
                Helper.classify(input)
              end
              """
            )
          end)

        refute output =~ "cannot determine whether"
      end)
    end

    test "warns when a Continuum.Pure helper calls an unmarked module" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            defmodule UnmarkedFromPure do
              def fetch(x), do: x
            end

            defmodule LaunderingPureHelper do
              use Continuum.Pure

              def lookup(x), do: UnmarkedFromPure.fetch(x)
            end
          end)

        assert output =~ "cannot determine whether"
        assert output =~ "UnmarkedFromPure"
      end)
    end

    test "raises when a Continuum.Pure helper calls an unmarked module under :error severity" do
      with_continuum_env([untrusted_call_severity: :error, trusted_modules: []], fn ->
        assert_raise CompileError, ~r/cannot determine whether/, fn ->
          defmodule UnmarkedFromPureError do
            def fetch(x), do: x
          end

          defmodule LaunderingPureHelperError do
            use Continuum.Pure

            def lookup(x), do: UnmarkedFromPureError.fetch(x)
          end
        end
      end)
    end

    test "a dynamic-receiver call in a Continuum.Pure helper warns" do
      output =
        capture_io(:standard_error, fn ->
          defmodule DynamicPureHelper do
            use Continuum.Pure

            def dispatch(m, x), do: m.handle(x)
          end
        end)

      assert output =~ "dynamic-receiver call"
      assert output =~ "m.handle/1"
    end

    test "a Continuum.Pure helper calling stdlib and other Pure modules stays silent" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            defmodule QuietPureDep do
              use Continuum.Pure

              def double(x), do: x * 2
            end

            defmodule QuietPureHelper do
              use Continuum.Pure

              def total(items), do: items |> Enum.map(&QuietPureDep.double/1) |> Enum.sum()
            end
          end)

        refute output =~ "cannot determine whether"
        refute output =~ "dynamic-receiver"
      end)
    end

    test "does not warn for trusted stdlib modules" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            compile_workflow("TrustedStdlib", """
            def run(input) do
              Enum.map(input, & &1)
            end
            """)
          end)

        refute output =~ "cannot determine whether"
      end)
    end

    test "does not warn for configured trusted modules" do
      suffix = unique_suffix("TrustedConfig")
      helper = Module.concat([__MODULE__, suffix, Helper])

      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: [helper]], fn ->
        output =
          capture_io(:standard_error, fn ->
            compile_helper_workflow(suffix, "def classify(input), do: input", """
            def run(input) do
              Helper.classify(input)
            end
            """)
          end)

        refute output =~ "cannot determine whether"
      end)
    end

    test "does not warn for activity module calls" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            compile_helper_workflow("ActivityCall", "def classify(input), do: input", """
            def run(input) do
              activity Helper.classify(input)
            end
            """)
          end)

        refute output =~ "cannot determine whether"
      end)
    end

    test "does not warn for explicit same-module helper calls" do
      with_continuum_env([untrusted_call_severity: :warn, trusted_modules: []], fn ->
        output =
          capture_io(:standard_error, fn ->
            compile_workflow("SameModuleHelper", """
            def run(input) do
              __MODULE__.classify(input)
            end

            def classify(input), do: input
            """)
          end)

        refute output =~ "cannot determine whether"
      end)
    end
  end

  describe "compensation warnings" do
    test "warns when compensate_all is paired with an uncompensated activity" do
      output =
        capture_io(:standard_error, fn ->
          compile_workflow("MissingCompensation", """
          def run(input) do
            activity __MODULE__.do_work(input)
            compensate_all()
          end

          def do_work(input), do: input
          """)
        end)

      assert output =~ "uses compensate_all"
      assert output =~ "activity without `compensate:`"
      assert output =~ "compensate: :none"
    end

    test "does not warn when the activity has compensation" do
      output =
        capture_io(:standard_error, fn ->
          compile_workflow("CompensatedActivity", """
          def run(input) do
            activity __MODULE__.do_work(input), compensate: {__MODULE__, :undo, [input]}
            compensate_all()
          end

          def do_work(input), do: {:ok, input}
          def undo(input), do: input
          """)
        end)

      refute output =~ "activity without `compensate:`"
    end

    test "warns when the uncompensated activity lives in a different clause" do
      output =
        capture_io(:standard_error, fn ->
          compile_workflow("CrossClauseCompensation", """
          def run(input) do
            prepare(input)
            compensate_all()
          end

          defp prepare(input) do
            activity __MODULE__.do_work(input)
          end

          def do_work(input), do: input
          """)
        end)

      assert output =~ "uses compensate_all"
      assert output =~ "activity without `compensate:`"
    end

    test "stays silent for an activity whose opts are not a literal keyword list" do
      output =
        capture_io(:standard_error, fn ->
          compile_workflow("DynamicOptsCompensation", """
          def run(input) do
            opts = [compensate: {__MODULE__, :undo, [input]}]
            activity __MODULE__.do_work(input), opts
            compensate_all()
          end

          def do_work(input), do: {:ok, input}
          def undo(input), do: input
          """)
        end)

      refute output =~ "activity without `compensate:`"
    end

    test "does not warn when the activity explicitly opts out" do
      output =
        capture_io(:standard_error, fn ->
          compile_workflow("CompensationOptOut", """
          def run(input) do
            activity __MODULE__.do_work(input), compensate: :none
            compensate_all()
          end

          def do_work(input), do: input
          """)
        end)

      refute output =~ "activity without `compensate:`"
    end
  end

  defp compile_and_get_hash(module_suffix, body) do
    src = """
    defmodule Continuum.WorkflowCompileTest.#{module_suffix} do
      use Continuum.Workflow, version: 1
      #{body}
    end
    """

    mod = Module.concat(__MODULE__, module_suffix)
    modules = Code.compile_string(src)
    assert Enum.any?(modules, fn {compiled, _bytecode} -> compiled == mod end)
    mod.__continuum_workflow__().version_hash
  end

  defp compile_helper_workflow(module_suffix, helper_body, workflow_body) do
    suffix =
      if is_atom(module_suffix) do
        module_suffix
      else
        unique_suffix(module_suffix)
      end

    src = """
    defmodule #{inspect(Module.concat([__MODULE__, suffix, Helper]))} do
      #{helper_body}
    end

    defmodule #{inspect(Module.concat([__MODULE__, suffix, Flow]))} do
      use Continuum.Workflow, version: 1
      alias #{inspect(Module.concat([__MODULE__, suffix, Helper]))}, as: Helper

      #{workflow_body}
    end
    """

    Code.compile_string(src)
  end

  defp compile_workflow(module_suffix, workflow_body) do
    suffix = unique_suffix(module_suffix)

    src = """
    defmodule #{inspect(Module.concat([__MODULE__, suffix, Flow]))} do
      use Continuum.Workflow, version: 1

      #{workflow_body}
    end
    """

    Code.compile_string(src)
  end

  defp unique_suffix(prefix), do: :"#{prefix}#{System.unique_integer([:positive])}"

  defp with_continuum_env(config, fun) do
    originals =
      Enum.map(config, fn {key, _value} ->
        {key, Application.fetch_env(:continuum, key)}
      end)

    Enum.each(config, fn {key, value} ->
      Application.put_env(:continuum, key, value)
    end)

    try do
      fun.()
    after
      Enum.each(originals, fn
        {key, {:ok, value}} -> Application.put_env(:continuum, key, value)
        {key, :error} -> Application.delete_env(:continuum, key)
      end)
    end
  end
end
