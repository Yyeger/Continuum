defmodule ContinuumExampleOrders.PaymentFlow do
  @moduledoc "Wait for one payment outcome, with a shared checkout deadline."
  use Continuum.Workflow, signals: [paid: :integer, cancelled: :atom, payment_failed: :binary]

  def run(_order) do
    await_any([:paid, :cancelled, :payment_failed], timeout: minutes(15))
  end
end
