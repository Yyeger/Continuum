defmodule Continuum.CronTest do
  use ExUnit.Case, async: true

  alias Continuum.RecurringSchedules.Cron

  test "ranges, lists, steps and named weekdays and months follow local calendar fields" do
    rule = "5,10-40/15 8-17/3 * jan,feb MON-FRI"

    assert {:ok, ~U[2024-01-08 08:05:00.000000Z]} =
             Cron.first(rule, "Etc/UTC", ~U[2024-01-05 17:40:00.000001Z])

    assert {:ok, ~U[2024-01-08 11:10:00.000000Z]} =
             Cron.first(rule, "Etc/UTC", ~U[2024-01-08 11:10:00Z])

    assert {:ok, ~U[2024-01-08 11:25:00.000000Z]} =
             Cron.first(rule, "Etc/UTC", ~U[2024-01-08 11:10:00.001Z])

    assert {:ok, ~U[2024-01-08 11:35:00.000000Z]} =
             Cron.first("5/15 * * * *", "Etc/UTC", ~U[2024-01-08 11:21:00Z])
  end

  test "restricted day fields match either condition, Sunday accepts 0 or 7" do
    for sunday <- ["SUN", "0", "7"] do
      assert {:ok, ~U[2024-01-07 00:00:00.000000Z]} =
               Cron.first("0 0 8 * #{sunday}", "Etc/UTC", ~U[2024-01-06 00:00:00Z])

      assert {:ok, ~U[2024-01-08 00:00:00.000000Z]} =
               Cron.first("0 0 8 * #{sunday}", "Etc/UTC", ~U[2024-01-07 00:01:00Z])
    end
  end

  test "the bounded calendar search crosses non-leap centuries" do
    assert {:ok, ~U[2104-02-29 00:00:00.000000Z]} =
             Cron.first("0 0 29 FEB *", "Etc/UTC", ~U[2096-03-01 00:00:00Z])
  end
end
