defmodule Mix.Tasks.Continuum.SetupTest do
  use Continuum.Test.DataCase, async: false

  alias Continuum.Schema.Run
  alias Continuum.Test.SQLiteRepo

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
  test "doctor accepts a current SQLite installation" do
    Continuum.Test.SQLiteCase.reset!()
    assert [] == Continuum.Setup.check(SQLiteRepo)
  end
end
