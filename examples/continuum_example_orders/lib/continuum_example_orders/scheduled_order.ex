defmodule ContinuumExampleOrders.ScheduledOrder do
  @moduledoc """
  Captures a scheduled order and waits for review. A rejection refunds the
  committed charge, including after the engine restarts.
  """

  use Continuum.Workflow, version: 1

  alias ContinuumExampleOrders.Activities.{RefundPayment, RetryingPayment}

  def run(%{"order_id" => order_id} = order) do
    {:ok, charge} =
      activity(RetryingPayment.run(order), compensate: {RefundPayment, :run, [order_id]})

    case await(signal(:fraud_review)) do
      :approved ->
        {:ok, charge.result}

      :rejected ->
        {:ok, {:ok, refund}} = compensate(charge)
        {:refunded, charge.result.payment_id, refund.refund_id}
    end
  end
end
