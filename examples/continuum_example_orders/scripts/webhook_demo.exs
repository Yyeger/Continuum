defmodule ContinuumExampleOrders.WebhookDemo do
  alias Continuum.Runtime.Instance
  alias ContinuumExampleOrders.{PaymentFlow, PaymentWebhook, Repo}

  @opts [
    instance: :continuum_example_orders,
    namespace: "retail",
    journal: Continuum.Runtime.Journal.Postgres
  ]

  def run do
    Logger.configure(level: :warning)
    event = Ecto.UUID.generate()
    {:ok, id} = Continuum.start(PaymentFlow, %{order_id: Ecto.UUID.generate()}, @opts)

    true =
      Enum.any?(1..200, fn _ ->
        Process.sleep(25)
        match?({:ok, %{state: :suspended}}, Continuum.get_run(id, @opts))
      end)

    # Pause just this engine so the crash happens after commit and before consumption.
    [{engine, _}] = Registry.lookup(Instance.lookup(@opts[:instance]).registry, id)
    :ok = :sys.suspend(engine)
    {:ok, %{notify: :delivered}} = PaymentWebhook.accept(id, event, 1_200)
    :ok = Continuum.Test.crash!(id, @opts)
    {:ok, %{notify: :duplicate}} = PaymentWebhook.accept(id, event, 1_200)
    {:error, :notify, :conflicting_payment, _} = PaymentWebhook.accept(id, event, 1_500)
    :ok = Continuum.Test.expire_lease!(id, @opts)

    {:ok, %{state: :completed, result: {:paid, 1_200}}} = Continuum.await(id, 15_000, @opts)
    {:ok, %{notify: :duplicate}} = PaymentWebhook.accept(id, event, 1_200)
    %PaymentWebhook{run_id: ^id, amount_cents: 1_200} = Repo.get!(PaymentWebhook, event)

    [%{type: :signal_awaited}, %{type: :signal_received, name: :paid, payload: 1_200}] =
      Continuum.Test.history(id, @opts)

    IO.puts("Recovered #{id} after commit. One receipt and one paid event for #{event}.")
  end
end

ContinuumExampleOrders.WebhookDemo.run()
