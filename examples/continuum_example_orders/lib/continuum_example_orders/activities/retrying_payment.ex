defmodule ContinuumExampleOrders.Activities.RetryingPayment do
  @moduledoc """
  Simulates a payment provider outage on the first attempt of a scheduled order.
  The worker supplies the durable attempt number, so no local counter is needed.
  """

  use Continuum.Activity,
    context: true,
    heartbeat_timeout: {:seconds, 3},
    timeout: {:seconds, 10},
    retry: [max_attempts: 3, base_ms: 250]

  alias Continuum.Activity.Context
  alias ContinuumExampleOrders.Activities.CapturePayment

  @impl true
  def run(%{attempt: 1}, _order) do
    # A returned {:error, reason} would be a business result. Raise to retry.
    raise "simulated payment provider outage"
  end

  def run(context, order) do
    :ok = Context.heartbeat(context, %{phase: :capturing})
    CapturePayment.run(order)
  end

  @impl true
  def idempotency_key(args), do: CapturePayment.idempotency_key(args)
end
