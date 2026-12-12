defmodule ContinuumExampleOrders.RecoveryDemo do
  alias Continuum.{ActivityOperations, Schedules, Test}
  alias ContinuumExampleOrders.ScheduledOrder

  @opts [instance: :continuum_example_orders, namespace: "retail"]

  def run do
    Logger.configure(level: :warning)
    order_id = "recovery-#{Ecto.UUID.generate()}"
    order = %{"order_id" => order_id, "total_cents" => 1_200}
    due = DateTime.add(DateTime.utc_now(), 1, :second)

    {:ok, schedule} =
      Continuum.schedule_at(
        ScheduledOrder,
        order,
        due,
        [attributes: %{order_id: order_id}] ++ @opts
      )

    {:ok, %{run_id: run_id}} = Schedules.get(schedule, @opts)
    IO.puts("Scheduled order #{order_id} for #{due} (run #{run_id})")

    lease = wait_for_review!(run_id)
    {:ok, %{state: :started, run_id: ^run_id}} = Schedules.get(schedule, @opts)
    payment_id = "pay_#{order_id}"

    before_crash = history(run_id)

    [
      %{type: :activity_scheduled, task_id: payment},
      %{
        type: :activity_completed,
        payload: {:ok, %{payment_id: ^payment_id, total_cents: 1_200}}
      },
      %{type: :signal_awaited, name: :fraud_review}
    ] = before_crash

    {:ok, %{attempts: [first, second]}} = ActivityOperations.get(payment, @opts)

    %{
      attempt: 1,
      outcome: :retrying,
      error: %RuntimeError{message: "simulated payment provider outage"}
    } = first

    %{attempt: 2, outcome: :completed} = second

    IO.puts("Payment #{payment_id} succeeded on attempt 2. Stopping the waiting engine.")

    # Only the demo's run is affected. Skip waiting for its real lease TTL.
    :ok = Test.crash!(run_id, @opts)
    :ok = Test.expire_lease!(run_id, @opts)
    new_lease = wait_for_review!(run_id, lease)
    ^before_crash = history(run_id)
    IO.puts("Recovered with a new lease (#{lease} -> #{new_lease}) and the same journal.")

    {:ok, :delivered} =
      Continuum.signal_unique(run_id, :fraud_review, :rejected, "review:#{order_id}", @opts)

    refund_id = "refund_#{order_id}"

    {:ok, %{state: :completed, result: {:refunded, ^payment_id, ^refund_id}}} =
      Continuum.await(run_id, 15_000, @opts)

    [
      %{type: :signal_received},
      %{type: :compensation_scheduled},
      %{type: :compensation_completed, result: {:ok, %{refund_id: ^refund_id}}}
    ] = Enum.drop(history(run_id), length(before_crash))

    IO.puts("Review rejected. One capture and one refund recorded (#{refund_id}).")
  end

  defp history(run_id), do: Test.history(run_id, journal: :postgres, instance: @opts[:instance])

  defp wait_for_review!(run_id, previous_lease \\ nil) do
    Enum.find_value(1..300, fn _ ->
      with {:ok, %{state: :suspended, lease_token: token}}
           when is_integer(token) and token != previous_lease <-
             Continuum.get_run(run_id, @opts),
           %{type: :signal_awaited} <- List.last(history(run_id)) do
        token
      else
        {:ok, %{state: :failed, error: error}} ->
          raise "run #{run_id} failed before review: #{inspect(error)}"

        _ ->
          Process.sleep(50)
          nil
      end
    end) || raise "timed out waiting for run #{run_id} to reach fraud review"
  end
end

ContinuumExampleOrders.RecoveryDemo.run()
