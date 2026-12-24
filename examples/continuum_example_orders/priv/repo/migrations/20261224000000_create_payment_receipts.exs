defmodule ContinuumExampleOrders.Repo.Migrations.CreatePaymentReceipts do
  use Ecto.Migration

  def change do
    create table(:payment_receipts, primary_key: false) do
      add(:event_id, :text, primary_key: true)
      add(:run_id, :uuid, null: false)
      add(:amount_cents, :integer, null: false)
    end
  end
end
