defmodule Continuum.RecurringSchedules.Cron do
  @moduledoc false

  alias Continuum.Runtime.SQL

  @months ~w(JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC) |> Enum.with_index(1) |> Map.new()
  @weekdays ~w(SUN MON TUE WED THU FRI SAT) |> Enum.with_index() |> Map.new()
  # A Gregorian century can put eight years between February 29s. Bound
  # impossible rules and permit a missing local date within that span.
  @search_days 12 * 366

  def first(expression, zone, starts_at) do
    with {:ok, rule} <- parse(expression, zone), do: seek(rule, starts_at, :forward)
  end

  def due(definition, now, budget) do
    with {:ok, rule} <- parse(definition.cron_expression, definition.time_zone) do
      cursor = definition.next_occurrence_at

      if definition.missed_policy == "skip" do
        # The stored UTC cursor is already committed, even after a tzdb change.
        # Search backward from now to avoid scanning an unbounded downtime.
        with {:ok, latest} <- seek(rule, now, :backward) do
          first = if DateTime.before?(latest, cursor), do: cursor, else: latest
          collect(rule, first, now, 1, [])
        end
      else
        collect(rule, cursor, now, min(budget, definition.max_catch_up), [])
      end
    end
  end

  def between(definition, from_at, until_at) do
    with {:ok, rule} <- parse(definition.cron_expression, definition.time_zone),
         {:ok, first} <- seek(rule, from_at, :forward),
         {:ok, slots, next} <- collect(rule, first, until_at, 100, []) do
      if DateTime.after?(next, until_at), do: {:ok, slots}, else: {:error, :too_many_occurrences}
    end
  end

  defp collect(rule, at, until_at, left, acc) do
    if left == 0 or DateTime.after?(at, until_at) do
      {:ok, Enum.reverse(acc), at}
    else
      with {:ok, next} <- seek(rule, SQL.add_utc(at, 1, :microsecond), :forward) do
        collect(rule, next, until_at, left - 1, [at | acc])
      end
    end
  end

  defp parse(expression, zone)
       when is_binary(expression) and byte_size(expression) <= 512 and
              is_binary(zone) and byte_size(zone) in 1..255 do
    with true <- String.valid?(expression) and String.valid?(zone),
         [minute, hour, day, month, weekday] <-
           expression |> String.upcase(:ascii) |> String.split(),
         {:ok, minutes} <- field(minute, 0..59),
         {:ok, hours} <- field(hour, 0..23),
         {:ok, days} <- field(day, 1..31),
         {:ok, months} <- field(month, 1..12, @months),
         {:ok, weekdays} <- field(weekday, 0..7, @weekdays) do
      {:ok,
       %{
         minutes: minutes,
         hours: hours,
         days: days,
         months: months,
         weekdays: Enum.map(weekdays, &rem(&1, 7)),
         either_day?: day != "*" and weekday != "*",
         zone: zone,
         database: database(zone)
       }}
    else
      _ -> {:error, :invalid_cron_expression}
    end
  end

  defp parse(_, zone) when not is_binary(zone) or byte_size(zone) not in 1..255,
    do: {:error, :invalid_time_zone}

  defp parse(_, _), do: {:error, :invalid_cron_expression}

  defp field(text, bounds, names \\ %{}) do
    values =
      text
      |> String.split(",")
      |> Enum.flat_map(&expand(&1, bounds, names))

    if :error in values, do: :error, else: {:ok, values |> Enum.uniq() |> Enum.sort()}
  end

  defp expand(text, bounds, names) do
    case String.split(text, "/") do
      [range] -> expand_range(range, bounds, names, nil)
      [range, step] -> expand_range(range, bounds, names, number(step, %{}))
      _ -> [:error]
    end
  end

  defp expand_range(range, bounds, names, step)
       when is_nil(step) or
              (is_integer(step) and step > 0 and step <= bounds.last - bounds.first + 1) do
    {low, high} =
      case String.split(range, "-") do
        ["*"] ->
          {bounds.first, bounds.last}

        [single] ->
          first = number(single, names)
          {first, if(step, do: bounds.last, else: first)}

        [a, "SUN"] when names == @weekdays ->
          first = number(a, names)
          {first, if(first == 0, do: 0, else: 7)}

        [a, b] ->
          {number(a, names), number(b, names)}

        _ ->
          {:error, :error}
      end

    if low in bounds and high in bounds and low <= high,
      do: Enum.to_list(low..high//(step || 1)),
      else: [:error]
  end

  defp expand_range(_, _, _, _), do: [:error]

  defp number(<<digit, _::binary>> = value, _) when digit in ?0..?9 and byte_size(value) <= 2 do
    case Integer.parse(value) do
      {number, ""} -> number
      _ -> :error
    end
  end

  defp number(name, names), do: Map.get(names, name, :error)

  defp database("Etc/UTC"), do: Calendar.UTCOnlyTimeZoneDatabase
  defp database(_zone), do: Calendar.get_time_zone_database()

  # A host timezone provider can be missing or temporarily offline. Keep
  # provider failures local to the definition, even inside a shared poll.
  defp lookup(fun) do
    fun.()
  rescue
    _ -> {:error, :time_zone_database_unavailable}
  catch
    :exit, _ -> {:error, :time_zone_database_unavailable}
  end

  defp seek(rule, bound, direction) do
    with {:ok, local} <- lookup(fn -> DateTime.shift_zone(bound, rule.zone, rule.database) end),
         {:ok, start} <- search_start(local, direction, rule.database) do
      threshold = start.hour * 60 + start.minute
      seek_local(rule, NaiveDateTime.to_date(start), bound, direction, threshold)
    else
      {:error, reason} -> {:error, {:invalid_time_zone, reason}}
    end
  end

  defp seek_local(rule, date, bound, direction, threshold) do
    step = if direction == :forward, do: 1, else: -1

    rule = %{
      rule
      | hours: ordered(rule.hours, direction),
        minutes: ordered(rule.minutes, direction)
    }

    Enum.find_value(0..@search_days, {:error, :no_cron_occurrence}, fn offset ->
      day = Date.add(date, step * offset)

      if matching_day?(day, rule) do
        first = if offset == 0, do: threshold, else: nil
        seek_time(day, rule, bound, direction, first)
      end
    end)
  rescue
    ArgumentError -> {:error, :no_cron_occurrence}
  end

  defp seek_time(day, rule, bound, direction, threshold) do
    Enum.find_value(rule.hours, fn hour ->
      Enum.find_value(rule.minutes, fn minute ->
        wall = hour * 60 + minute

        if is_nil(threshold) or (direction == :forward and wall >= threshold) or
             (direction == :backward and wall <= threshold) do
          candidate = NaiveDateTime.new!(day, Time.new!(hour, minute, 0))
          resolve(rule, candidate, bound, direction)
        end
      end)
    end)
  end

  defp ordered(list, :forward), do: list
  defp ordered(list, :backward), do: Enum.reverse(list)

  # In the second copy of a repeated interval the latest eligible instant
  # may have a later wall time, even on the next local date. Start at the
  # wall time under the old offset. resolve/4 still checks the UTC bound.
  defp search_start(local, :backward, database) do
    wall = DateTime.to_naive(local)

    case lookup(fn -> DateTime.from_naive(wall, local.time_zone, database) end) do
      {:ambiguous, first, _} ->
        {:ok, NaiveDateTime.add(wall, DateTime.diff(local, first))}

      {:error, _} = error ->
        error

      _ ->
        {:ok, wall}
    end
  end

  defp search_start(local, :forward, _), do: {:ok, DateTime.to_naive(local)}

  defp matching_day?(date, rule) do
    day? = date.day in rule.days
    weekday? = rem(Date.day_of_week(date), 7) in rule.weekdays
    matches? = if rule.either_day?, do: day? or weekday?, else: day? and weekday?
    date.month in rule.months and matches?
  end

  defp resolve(rule, candidate, bound, direction) do
    case lookup(fn -> DateTime.from_naive(candidate, rule.zone, rule.database) end) do
      {:gap, _, _} -> nil
      {:ambiguous, first, _} -> accept(first, bound, direction)
      {:ok, instant} -> accept(instant, bound, direction)
      {:error, reason} -> {:error, {:invalid_time_zone, reason}}
    end
  end

  defp accept(instant, bound, direction) do
    if (direction == :forward and not DateTime.before?(instant, bound)) or
         (direction == :backward and not DateTime.after?(instant, bound)) do
      {:ok,
       instant |> DateTime.shift_zone!("Etc/UTC", Calendar.UTCOnlyTimeZoneDatabase) |> SQL.usec()}
    end
  end
end
