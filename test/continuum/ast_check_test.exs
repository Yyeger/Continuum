defmodule Continuum.AstCheckTest do
  use ExUnit.Case, async: true

  alias Continuum.AstCheck

  describe "scan/2" do
    test "passes through pure code" do
      ast =
        quote do
          fn items ->
            Enum.reduce(items, 0, fn x, acc -> x.price + acc end)
          end
        end

      assert :ok == AstCheck.scan(ast)
    end

    test "rejects direct scheduling and reading mutable calendar rules" do
      ast =
        quote do
          Continuum.schedule_at(Invoice, input, at)
          Continuum.schedule_cron(Invoice, input, "0 9 1 * *", opts)
          Continuum.Schedules.cron(Invoice, input, "0 9 1 * *", opts)
          Continuum.RecurringSchedules.Cron.first(expression, zone, at)
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, & &1.mfa) == [
               {Continuum, :schedule_at},
               {Continuum, :schedule_cron},
               {Continuum.Schedules, :cron},
               {Continuum.RecurringSchedules.Cron, :first}
             ]
    end

    test "rejects DateTime.utc_now/0 with a remediation hint" do
      ast =
        quote do
          DateTime.utc_now()
        end

      assert {:error, [violation]} = AstCheck.scan(ast, "test/fake.ex")
      assert violation.mfa == {DateTime, :utc_now}
      assert violation.hint =~ "Continuum.now/0"
      assert violation.file == "test/fake.ex"
    end

    test "rejects :rand.uniform/0" do
      ast =
        quote do
          :rand.uniform()
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {:rand, :uniform}
      assert violation.hint =~ "Continuum.random/0"
    end

    test "rejects random Enum operations in qualified, aliased, captured, and piped forms" do
      ast =
        quote do
          alias Enum, as: E
          Enum.random([1, 2])
          E.take_random([1, 2], 1)
          (&Enum.shuffle/1).([1, 2])
          [1, 2] |> Enum.random()
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, & &1.mfa) == [
               {Enum, :random},
               {Enum, :take_random},
               {Enum, :shuffle},
               {Enum, :random}
             ]

      assert Enum.all?(violations, &String.contains?(&1.hint, "Continuum.random/0"))
    end

    test "rejects Logger calls at every level with a Continuum.log hint" do
      ast =
        quote do
          require Logger
          Logger.debug("d")
          Logger.info("i")
          Logger.notice("n")
          Logger.warning("w")
          Logger.error("e")
          Logger.critical("c")
          Logger.alert("a")
          Logger.emergency("x")
          Logger.log(:info, "l")
          Logger.bare_log(:info, "b")
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, & &1.mfa) == [
               {Logger, :debug},
               {Logger, :info},
               {Logger, :notice},
               {Logger, :warning},
               {Logger, :error},
               {Logger, :critical},
               {Logger, :alert},
               {Logger, :emergency},
               {Logger, :log},
               {Logger, :bare_log}
             ]

      assert Enum.all?(violations, &String.contains?(&1.hint, "Continuum.log("))
    end

    test "rejects Logger levels through an alias and a pipe" do
      ast =
        quote do
          alias Logger, as: L
          L.info("aliased")
          "piped" |> Logger.error()
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert Enum.map(violations, & &1.mfa) == [{Logger, :info}, {Logger, :error}]
    end

    test "rejects Logger process metadata mutation" do
      ast =
        quote do
          # credo:disable-for-next-line Credo.Check.Warning.MissedMetadataKeyInLoggerConfig
          Logger.metadata(run: 1)
          Logger.reset_metadata()
          Logger.put_process_level(self(), :debug)
          Logger.delete_process_level(self())
        end

      assert {:error, violations} = AstCheck.scan(ast)

      mfas = Enum.map(violations, & &1.mfa)
      assert {Logger, :metadata} in mfas
      assert {Logger, :reset_metadata} in mfas
      assert {Logger, :put_process_level} in mfas
      assert {Logger, :delete_process_level} in mfas
    end

    test "rejects ETS access" do
      ast =
        quote do
          :ets.lookup(:my_table, :my_key)
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {:ets, :lookup}
    end

    test "rejects the rest of the ETS surface through the module denylist" do
      ast =
        quote do
          :ets.new(:t, [])
          :ets.select(:t, [])
          :ets.match_object(:t, {:_, :_})
          :ets.tab2list(:t)
          :ets.first(:t)
          :ets.next(:t, :k)
          :ets.foldl(fn x, acc -> [x | acc] end, [], :t)
          :ets.delete(:t, :k)
          :ets.update_counter(:t, :k, 1)
          :ets.info(:t)
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert Enum.count_until(violations, 11) == 10
      assert Enum.all?(violations, &(elem(&1.mfa, 0) == :ets))
      assert Enum.all?(violations, &String.contains?(&1.hint, "ETS bypasses the journal"))
    end

    test "rejects the rest of the File surface through the module denylist" do
      ast =
        quote do
          File.exists?("/tmp/x")
          File.ls("/tmp")
          File.rm("/tmp/x")
          File.rm_rf("/tmp/x")
          File.mkdir_p("/tmp/x")
          File.cp("/tmp/x", "/tmp/y")
          File.open("/tmp/x")
          File.stat("/tmp/x")
          File.stream!("/tmp/x")
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert Enum.count_until(violations, 10) == 9
      assert Enum.all?(violations, &(elem(&1.mfa, 0) == File))
      assert Enum.all?(violations, &String.contains?(&1.hint, "file system access"))
    end

    test "the per-function hint still wins over the module hint" do
      ast =
        quote do
          File.read!("/tmp/x")
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {File, :read!}
      assert violation.hint =~ "activity(MyActivities.read(path))"
    end

    test "rejects :timer blocking and scheduling calls" do
      ast =
        quote do
          :timer.sleep(1000)
          :timer.send_after(1000, :wake)
          :timer.apply_after(1000, M, :f, [])
          :timer.tc(M, :f, [])
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, & &1.mfa) == [
               {:timer, :sleep},
               {:timer, :send_after},
               {:timer, :apply_after},
               {:timer, :tc}
             ]

      assert hd(violations).hint =~ "timer(milliseconds)"
    end

    test "leaves the pure :timer unit converters alone" do
      ast =
        quote do
          :timer.seconds(5) + :timer.minutes(1) + :timer.hours(1) + :timer.hms(0, 0, 1)
        end

      assert :ok == AstCheck.scan(ast)
    end

    test "rejects stdin reads and IO.warn" do
      ast =
        quote do
          IO.gets("> ")
          IO.read(:line)
          IO.binread(:line)
          IO.binwrite("x")
          IO.warn("x")
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, & &1.mfa) == [
               {IO, :gets},
               {IO, :read},
               {IO, :binread},
               {IO, :binwrite},
               {IO, :warn}
             ]
    end

    test "leaves the pure IO conversions alone" do
      ast =
        quote do
          IO.iodata_to_binary(["a", "b"]) <> IO.chardata_to_string(~c"c")
        end

      assert :ok == AstCheck.scan(ast)
    end

    test "rejects shared-state and network modules in full" do
      ast =
        quote do
          :counters.add(ref, 1, 1)
          :atomics.add(ref, 1, 1)
          :mnesia.dirty_read({:t, :k})
          :httpc.request("http://example.com")
          :gen_tcp.connect(~c"localhost", 80, [])
          :gen_udp.open(0)
          :ssl.connect(~c"localhost", 443, [])
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, &elem(&1.mfa, 0)) == [
               :counters,
               :atomics,
               :mnesia,
               :httpc,
               :gen_tcp,
               :gen_udp,
               :ssl
             ]
    end

    test "rejects host and socket introspection but keeps :inet address conversion" do
      ast =
        quote do
          :inet.gethostname()
          :inet.getaddr(~c"localhost", :inet)
          :inet.ntoa({127, 0, 0, 1})
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert Enum.map(violations, & &1.mfa) == [{:inet, :gethostname}, {:inet, :getaddr}]
    end

    test "rejects Function.capture/3 (dynamic dispatch laundering)" do
      ast =
        quote do
          Function.capture(DateTime, :utc_now, 0)
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {Function, :capture}
    end

    test "rejects raw Process.send_after (and the self() inside it)" do
      ast =
        quote do
          Process.send_after(self(), :wake, 1000)
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert Enum.map(violations, & &1.mfa) == [{Process, :send_after}, {Kernel, :self}]

      assert Enum.find(violations, &(&1.mfa == {Process, :send_after})).hint =~
               "timer(milliseconds)"
    end

    test "rejects process dictionaries and node-local process inspection" do
      ast =
        quote do
          Process.put(:key, :value)
          Process.get(:key)
          Process.delete(:key)
          Process.get_keys()
          Process.info(self(), :messages)
          Process.whereis(:worker)
          Process.register(self(), :worker)
          Process.alive?(self())
          :erlang.put(:key, :value)
          :erlang.get(:key)
          :erlang.erase(:key)
          :erlang.process_info(self())
          :erlang.registered()
        end

      assert {:error, violations} = AstCheck.scan(ast)
      mfas = MapSet.new(violations, & &1.mfa)

      for mfa <- [
            {Process, :put},
            {Process, :get},
            {Process, :delete},
            {Process, :get_keys},
            {Process, :info},
            {Process, :whereis},
            {Process, :register},
            {Process, :alive?},
            {:erlang, :put},
            {:erlang, :get},
            {:erlang, :erase},
            {:erlang, :process_info},
            {:erlang, :registered}
          ] do
        assert MapSet.member?(mfas, mfa), "expected #{inspect(mfa)} to be rejected"
      end
    end

    test "resolves aliased and imported process dictionary calls" do
      ast =
        quote do
          alias Process, as: P
          P.get(:aliased)
          import Process, only: [put: 2]
          put(:imported, true)
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert Enum.map(violations, & &1.mfa) == [{Process, :get}, {Process, :put}]
    end

    test "rejects process-local calls in guard AST" do
      ast =
        quote do
          value when Process.get(:guard_key) == value -> :match
        end

      assert {:error, [%{mfa: {Process, :get}}]} = AstCheck.scan(ast)
    end

    test "rejects application environment reads" do
      ast =
        quote do
          Application.get_env(:my_app, :mode)
          Application.fetch_env(:my_app, :mode)
          Application.fetch_env!(:my_app, :mode)
          Application.get_all_env(:my_app)
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert MapSet.new(violations, & &1.mfa) ==
               MapSet.new([
                 {Application, :get_env},
                 {Application, :fetch_env},
                 {Application, :fetch_env!},
                 {Application, :get_all_env}
               ])
    end

    test "rejects Continuum facade calls that would mutate runtime state" do
      ast =
        quote do
          Continuum.start(MyFlow, %{id: 1})
          Continuum.signal("run-id", :approved, :ok)
          Continuum.cancel("run-id")
          Continuum.await("run-id", 1_000)
        end

      assert {:error, violations} = AstCheck.scan(ast)

      mfas = Enum.map(violations, & &1.mfa)
      assert {Continuum, :start} in mfas
      assert {Continuum, :signal} in mfas
      assert {Continuum, :cancel} in mfas
      assert {Continuum, :await} in mfas

      signal_violation = Enum.find(violations, &(&1.mfa == {Continuum, :signal}))
      assert signal_violation.hint =~ "signal/3 is a side effect"
    end

    test "remediation hints reference only current workflow APIs" do
      hints = AstCheck.forbidden_calls() |> Map.values() |> Enum.join("\n")

      refute hints =~ "Continuum.activity"
      assert hints =~ "Continuum.log(:info, message)"
      refute hints =~ "Continuum.signal_child"
      refute hints =~ "planned post"
      refute hints =~ "Continuum.workflow_info"
      refute hints =~ "Continuum.timer"
    end

    test "the remediation forms compile as a workflow" do
      suffix = System.unique_integer([:positive])

      source = """
      defmodule Continuum.RemediationActivity#{suffix} do
        use Continuum.Activity, retry: [max_attempts: 1]
        def log(message), do: message
      end

      defmodule Continuum.RemediationChild#{suffix} do
        use Continuum.Workflow, version: 1
        def run(input), do: {:ok, input}
      end

      defmodule Continuum.RemediationFlow#{suffix} do
        use Continuum.Workflow, version: 1

        def run(input) do
          now = Continuum.now()
          today = Continuum.today()
          uuid = Continuum.uuid4()
          random = Continuum.random()
          timer(1)
          logged = Continuum.log(:info, inspect(input))
          child = await(child(Continuum.RemediationChild#{suffix}.run(input)))
          {now, today, uuid, random, logged, child}
        end
      end
      """

      compiled_modules = source |> Code.compile_string() |> Enum.map(&elem(&1, 0))

      assert Module.concat(Continuum, "RemediationActivity#{suffix}") in compiled_modules
      assert Module.concat(Continuum, "RemediationChild#{suffix}") in compiled_modules
      assert Module.concat(Continuum, "RemediationFlow#{suffix}") in compiled_modules
    end

    test "rejects cluster topology and remote call APIs" do
      ast =
        quote do
          :pg.get_members(:continuum, {:default, "run"})
          :rpc.call(:node, Mod, :fun, [])
          :erpc.call(:node, Mod, :fun, [])
        end

      assert {:error, violations} = AstCheck.scan(ast)

      mfas = Enum.map(violations, & &1.mfa)
      assert {:pg, :get_members} in mfas
      assert {:rpc, :call} in mfas
      assert {:erpc, :call} in mfas
    end

    test "rejects File.read! deep inside an expression" do
      ast =
        quote do
          fn ->
            data = File.read!("/etc/secrets")
            String.split(data, "\n")
          end
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {File, :read!}
    end

    test "collects multiple violations" do
      ast =
        quote do
          fn ->
            now = DateTime.utc_now()
            r = :rand.uniform()
            {now, r}
          end
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert [_, _] = violations

      mfas = Enum.map(violations, & &1.mfa)
      assert {DateTime, :utc_now} in mfas
      assert {:rand, :uniform} in mfas
    end

    test "rejects unqualified Kernel calls: apply, spawn, send, self, make_ref, node" do
      ast =
        quote do
          fn ->
            apply(DateTime, :utc_now, [])
            spawn(fn -> :ok end)
            spawn_link(fn -> :ok end)
            send(some_pid, :message)
            make_ref()
            node()
          end
        end

      assert {:error, violations} = AstCheck.scan(ast)
      mfas = Enum.map(violations, & &1.mfa)

      assert {Kernel, :apply} in mfas
      assert {Kernel, :spawn} in mfas
      assert {Kernel, :spawn_link} in mfas
      assert {Kernel, :send} in mfas
      assert {Kernel, :make_ref} in mfas
      assert {Kernel, :node} in mfas
    end

    test "does not flag local calls that merely share a banned name at another arity" do
      ast =
        quote do
          send(a, b, c)
        end

      assert :ok == AstCheck.scan(ast)
    end

    test "rejects receive blocks outright" do
      ast =
        quote do
          receive do
            :go -> :ok
          after
            5_000 -> :timeout
          end
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {Kernel.SpecialForms, :receive}
      assert violation.hint =~ "await signal"
    end

    test "resolves in-body imports: bare utc_now() after import DateTime is rejected" do
      ast =
        quote do
          import DateTime
          utc_now()
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {DateTime, :utc_now}
      assert violation.hint =~ "Continuum.now/0"
    end

    test "import only:/except: lists are honored when literal" do
      excluded =
        quote do
          import DateTime, only: [to_unix: 1]
          utc_now()
        end

      assert :ok == AstCheck.scan(excluded)

      included =
        quote do
          import DateTime, only: [utc_now: 0]
          utc_now()
        end

      assert {:error, [%{mfa: {DateTime, :utc_now}}]} = AstCheck.scan(included)

      excepted =
        quote do
          import DateTime, except: [utc_now: 0]
          utc_now()
        end

      assert :ok == AstCheck.scan(excepted)
    end

    test "rejects every spelling of the wall clock and the system environment" do
      ast =
        quote do
          System.fetch_env("MODE")
          NaiveDateTime.local_now()
          :erlang.timestamp()
          :erlang.localtime()
          :erlang.universaltime()
          :calendar.local_time()
          :calendar.universal_time()
        end

      assert {:error, violations} = AstCheck.scan(ast)

      assert Enum.map(violations, & &1.mfa) == [
               {System, :fetch_env},
               {NaiveDateTime, :local_now},
               {:erlang, :timestamp},
               {:erlang, :localtime},
               {:erlang, :universaltime},
               {:calendar, :local_time},
               {:calendar, :universal_time}
             ]
    end

    test "rejects :erlang and :os time/uniqueness primitives" do
      ast =
        quote do
          fn ->
            :erlang.system_time(:millisecond)
            :erlang.monotonic_time()
            :erlang.unique_integer([:monotonic])
            :erlang.make_ref()
            :os.system_time()
            :os.timestamp()
          end
        end

      assert {:error, violations} = AstCheck.scan(ast)
      mfas = Enum.map(violations, & &1.mfa)

      assert {:erlang, :system_time} in mfas
      assert {:erlang, :monotonic_time} in mfas
      assert {:erlang, :unique_integer} in mfas
      assert {:erlang, :make_ref} in mfas
      assert {:os, :system_time} in mfas
      assert {:os, :timestamp} in mfas
    end

    test "rejects :erlang.apply/3 (parity with Kernel.apply)" do
      ast =
        quote do
          :erlang.apply(DateTime, :utc_now, [])
        end

      assert {:error, violations} = AstCheck.scan(ast)
      assert {:erlang, :apply} in Enum.map(violations, & &1.mfa)
    end

    test "resolves in-body alias ... as: before the denylist lookup" do
      ast =
        quote do
          alias DateTime, as: D
          D.utc_now()
        end

      assert {:error, [violation]} = AstCheck.scan(ast)
      assert violation.mfa == {DateTime, :utc_now}
    end

    test "an aliased user module named DateTime is not a false positive" do
      ast =
        quote do
          alias MyApp.Legacy.DateTime
          DateTime.utc_now()
        end

      assert :ok == AstCheck.scan(ast)
    end

    test "multi-alias form (alias Mod.{A, B}) is tracked" do
      ast =
        quote do
          alias Util.{DateTime, Money}
          DateTime.utc_now()
          Money.new(100)
        end

      assert :ok == AstCheck.scan(ast)
    end

    test "format/1 produces a readable diagnostic" do
      {:error, violations} =
        AstCheck.scan(quote(do: DateTime.utc_now()), "test/foo.ex")

      output = AstCheck.format(violations)
      assert output =~ "Determinism violation"
      assert output =~ "Continuum.now/0"
    end
  end

  describe "denylist coverage" do
    test "every entry has a non-empty hint" do
      for {{mod, fun}, hint} <- AstCheck.forbidden_calls() do
        assert is_atom(mod), "module must be an atom: #{inspect({mod, fun})}"
        assert is_atom(fun), "function must be an atom: #{inspect({mod, fun})}"
        assert is_binary(hint) and hint != "", "missing hint for #{inspect({mod, fun})}"
      end
    end

    test "trusted stdlib modules are non-empty atoms" do
      for mod <- AstCheck.trusted_stdlib() do
        assert is_atom(mod)
      end
    end
  end
end
