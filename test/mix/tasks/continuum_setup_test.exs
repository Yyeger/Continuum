defmodule Mix.Tasks.Continuum.SetupTest do
  use Continuum.Test.DataCase, async: false

  alias Continuum.Schema.Run
  alias Continuum.Test.SQLiteRepo

  defmodule BillingRepo do
    use Ecto.Repo, otp_app: :continuum, adapter: Ecto.Adapters.Postgres
  end

  setup do
    shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)
    on_exit(fn -> Mix.shell(shell) end)
  end

  @tag :tmp_dir
  test "install detects the adapter and never duplicates migrations", %{tmp_dir: dir} do
    for repo <- [Repo, SQLiteRepo] do
      path = Path.join(dir, inspect(repo))
      File.mkdir_p!(path)

      File.cd!(path, fn ->
        args = ["--repo", inspect(repo)]
        Mix.Task.rerun("continuum.install", args)
        [file] = Path.wildcard("priv/**/migrations/*.exs")
        contents = File.read!(file)
        assert contents =~ "continuum_runs"
        assert String.contains?(contents, "continuum_sequences") == (repo == SQLiteRepo)
        Mix.Task.rerun("continuum.install", args)
        assert [^file] = Path.wildcard("priv/**/migrations/*.exs")
        assert File.read!(file) == contents
        assert_received {:mix_shell, :info, ["Found a Continuum migration." <> _]}
      end)
    end
  end

  @tag :tmp_dir
  test "installation and upgrades use Ecto's repository-specific migrations path", %{tmp_dir: dir} do
    File.cd!(dir, fn ->
      args = ["--repo", inspect(BillingRepo)]
      Mix.Task.rerun("continuum.install", args)
      Mix.Task.rerun("continuum.install", args)
      Mix.Task.rerun("continuum.gen.migration", args ++ ["--from", "0.10.0"])
      assert [_] = Path.wildcard("priv/billing_repo/migrations/*_create_continuum_tables.exs")

      assert [_] =
               Path.wildcard("priv/billing_repo/migrations/*_add_continuum_cron_schedules.exs")

      refute File.exists?("priv/repo")
    end)
  end

  test "doctor checks the selected repo, configuration and required versions" do
    previous = Application.fetch_env(:continuum, :journal)

    on_exit(fn ->
      case previous do
        :error -> Application.delete_env(:continuum, :journal)
        {:ok, module} -> Application.put_env(:continuum, :journal, module)
      end
    end)

    Application.put_env(:continuum, :journal, Continuum.Runtime.Journal.InMemory)
    assert Enum.any?(Continuum.Setup.check(Repo), &String.contains?(&1, "journal"))
    Application.put_env(:continuum, :journal, Continuum.Runtime.Journal.Postgres)
    Mix.Task.rerun("continuum.doctor", ["--repo", inspect(Repo)])
    assert_received {:mix_shell, :info, ["Continuum checks passed" <> _]}

    Repo.insert!(%Run{
      id: Ecto.UUID.generate(),
      workflow: "Missing.Flow",
      version_hash: "old",
      state: "suspended",
      input: :erlang.term_to_binary(nil)
    })

    assert_raise Mix.Error, ~r/checks failed/, fn ->
      Mix.Task.rerun("continuum.doctor", ["--repo", inspect(Repo)])
    end

    assert_received {:mix_shell, :error, ["Missing workflow Missing.Flow" <> _]}
  end

  test "doctor catches a missing column before attempting a version query" do
    Repo.query!("ALTER TABLE continuum_schedules DROP COLUMN last_error")

    assert ["Missing continuum_schedules columns last_error" | _] =
             Enum.filter(Continuum.Setup.check(Repo), &String.starts_with?(&1, "Missing"))
  end

  @tag :sqlite
  test "doctor reports the same missing optional Oban dependency as runtime startup" do
    # Check a consumer without Oban in a separate VM, leaving this VM's code path intact.
    oban_path = Application.app_dir(:oban, "ebin")

    paths =
      :code.get_path()
      |> Enum.map(&Path.expand(to_string(&1)))
      |> List.delete(oban_path)
      |> Enum.flat_map(&["-pa", &1])

    script = """
    false = Code.ensure_loaded?(Oban)
    Mix.start()
    {:ok, _} = Application.ensure_all_started(:ecto_sqlite3)
    repo = Continuum.Test.SQLiteRepo
    Application.put_env(:continuum, :repo, repo)
    Application.put_env(:continuum, :journal, Continuum.Runtime.Journal.SQLite)
    Application.put_env(:continuum, :activity_executor, {:oban, queue: :test})
    {:ok, _} = repo.start_link(database: ":memory:", pool_size: 1)
    Continuum.Test.SQLiteCase.migrate!(repo, log: false)

    [issue] = Continuum.Setup.check(repo)
    true = String.contains?(issue, "requires adding :oban")
    [] = Continuum.Setup.check(repo, named: true)
    try do
      Continuum.children()
      raise "startup should have rejected the missing executor"
    rescue
      error in ArgumentError -> ^issue = Exception.message(error)
    end
    """

    {output, status} =
      System.cmd(System.find_executable("elixir"), paths ++ ["-e", script],
        stderr_to_stdout: true
      )

    assert status == 0, output
  end

  test "doctor rejects a missing default repo even with an explicit database" do
    old = Application.fetch_env!(:continuum, :repo)
    on_exit(fn -> Application.put_env(:continuum, :repo, old) end)
    Application.delete_env(:continuum, :repo)
    args = ["--repo", inspect(Repo)]
    assert_raise Mix.Error, ~r/checks failed/, fn -> Mix.Task.rerun("continuum.doctor", args) end
    assert_received {:mix_shell, :error, ["Set config :continuum, repo:" <> _]}
    Mix.Task.rerun("continuum.doctor", ["--named" | args])
    assert_received {:mix_shell, :info, ["Continuum database and version checks passed" <> _]}
  end

  test "doctor requires the PostgreSQL lease sequence" do
    Repo.query!("DROP SEQUENCE continuum_lease_token_seq")

    assert Enum.any?(
             Continuum.Setup.check(Repo),
             &String.contains?(&1, "continuum_lease_token_seq")
           )
  end

  @tag :sqlite
  test "doctor requires the SQLite counter and leaves its value unchanged" do
    Continuum.Test.SQLiteCase.reset!()

    assert {:error, :rolled_back} =
             SQLiteRepo.transaction(fn ->
               statement = "SELECT value FROM continuum_sequences WHERE name = 'lease_token'"
               before = SQLiteRepo.query!(statement).rows
               assert [] == Continuum.Setup.check(SQLiteRepo, named: true)
               assert SQLiteRepo.query!(statement).rows == before
               SQLiteRepo.query!("DELETE FROM continuum_sequences")

               assert ["Missing or invalid SQLite lease_token" <> _] =
                        Continuum.Setup.check(SQLiteRepo, named: true)

               SQLiteRepo.query!("DROP TABLE continuum_sequences")

               assert ["Missing or invalid SQLite lease_token" <> _] =
                        Continuum.Setup.check(SQLiteRepo, named: true)

               SQLiteRepo.rollback(:rolled_back)
             end)
  end
end
