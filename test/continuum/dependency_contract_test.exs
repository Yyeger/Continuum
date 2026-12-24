defmodule Continuum.DependencyContractTest do
  use ExUnit.Case, async: true

  test "Postgrex is required because public runtime modules reference its structs" do
    assert {:postgrex, requirement} =
             Mix.Project.config()
             |> Keyword.fetch!(:deps)
             |> Enum.find(&match?({:postgrex, _}, &1))

    refute Version.match?("0.22.4", requirement)
    refute Version.match?("0.23.0", requirement)
    assert Version.match?("0.23.1", requirement)
  end

  test "database dependencies exclude vulnerable releases" do
    deps = Keyword.fetch!(Mix.Project.config(), :deps)

    assert {:db_connection, db_connection} = List.keyfind(deps, :db_connection, 0)
    refute Version.match?("2.10.2", db_connection)
    assert Version.match?("2.10.3", db_connection)

    assert {:decimal, decimal} = List.keyfind(deps, :decimal, 0)
    refute Version.match?("3.2.0", decimal)
    assert Version.match?("3.2.1", decimal)
  end

  test "Observer requires patched Phoenix, LiveView and Plug releases when installed" do
    deps = Keyword.fetch!(Mix.Project.config(), :deps)

    assert {:phoenix, phoenix, _} = List.keyfind(deps, :phoenix, 0)
    refute Version.match?("1.7.25", phoenix)
    assert Version.match?("1.7.26", phoenix)
    refute Version.match?("1.8.17", phoenix)

    unless System.get_env("CONTINUUM_MINIMUM_DEPS") == "1" do
      assert Version.match?("1.8.18", phoenix)
    end

    assert {:phoenix_live_view, live_view, [optional: true]} =
             List.keyfind(deps, :phoenix_live_view, 0)

    refute Version.match?("1.2.16", live_view)
    assert Version.match?("1.2.17", live_view)

    assert {:plug, plug, [optional: true]} = List.keyfind(deps, :plug, 0)
    refute Version.match?("1.20.6", plug)
    assert Version.match?("1.21.0", plug)
  end
end
