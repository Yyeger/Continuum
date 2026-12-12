defmodule ContinuumExampleOrders.ScheduledOrderTest do
  use ExUnit.Case, async: false

  alias Continuum.Test
  alias ContinuumExampleOrders.Activities.{RefundPayment, RetryingPayment}
  alias ContinuumExampleOrders.ScheduledOrder

  @order %{"order_id" => "ord-1", "total_cents" => 1_200}

  setup do
    Test.reset_in_memory!()
    :ok
  end

  test "an approved payment remains captured" do
    id = start_order()
    :ok = Test.inject_signal(id, :fraud_review, :approved)
    assert {:ok, %{result: {:ok, %{payment_id: "pay_ord-1"}}}} = Continuum.await(id)
    refute_received {:refund, _}
  end

  test "a rejected order refunds its payment" do
    id = start_order()
    :ok = Test.inject_signal(id, :fraud_review, :rejected)
    assert {:ok, %{result: {:refunded, "pay_ord-1", "refund_ord-1"}}} = Continuum.await(id)
    assert_received {:refund, "ord-1"}
    refute_received {:refund, _}
  end

  defp start_order do
    owner = self()

    activities = %{
      {RetryingPayment, :run} => {:ok, %{payment_id: "pay_ord-1"}},
      {RefundPayment, :run} => fn id ->
        send(owner, {:refund, id})
        {:ok, %{refund_id: "refund_#{id}"}}
      end
    }

    {:ok, id} = Test.start_synchronous(ScheduledOrder, @order, activities: activities)
    id
  end
end
