defmodule ContinuumExampleOrders.PaymentWebhook do
  @moduledoc """
  Persist a verified payment event and notify its workflow atomically.

  The caller verifies the provider signature and looks up the retail order
  and run ID before calling this function.
  """
  use Ecto.Schema
  alias ContinuumExampleOrders.Repo

  @primary_key {:event_id, :string, autogenerate: false}
  schema "payment_receipts" do
    field(:run_id, Ecto.UUID)
    field(:amount_cents, :integer)
  end

  @doc "Accept a payment and recognize redelivery, even after the workflow finishes."
  def accept(run_id, event_id, cents) when is_integer(cents) and cents > 0 do
    receipt = %{event_id: event_id, run_id: run_id, amount_cents: cents}

    Ecto.Multi.new()
    |> Ecto.Multi.insert_all(:receipt, __MODULE__, [receipt],
      on_conflict: :nothing,
      conflict_target: [:event_id]
    )
    |> Ecto.Multi.merge(fn
      %{receipt: {1, _}} ->
        Continuum.Multi.signal(Ecto.Multi.new(), :notify, run_id, :paid, cents,
          instance: :continuum_example_orders,
          namespace: "retail",
          delivery_id: event_id
        )

      %{receipt: {0, _}} ->
        # A committed receipt proves delivery because both writes share a transaction.
        Ecto.Multi.run(Ecto.Multi.new(), :notify, fn repo, _ ->
          case repo.get!(__MODULE__, event_id) do
            %{run_id: ^run_id, amount_cents: ^cents} -> {:ok, :duplicate}
            _ -> {:error, :conflicting_payment}
          end
        end)
    end)
    |> Continuum.Multi.transaction(Repo)
  end
end
