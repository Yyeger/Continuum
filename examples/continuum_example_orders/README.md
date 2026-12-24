# Continuum Example Orders

Minimal Phoenix example app for Continuum. It starts an order checkout
workflow, waits for a fraud-review signal, then ships or compensates the
payment capture. It also includes a parent/child batch workflow that fans out
one order child per input order, plus a subscription-style `continue_as_new`
workflow with a per-workflow snapshot threshold. The smoke script covers the
v0.5 namespace and query API by starting orders in two namespaces and querying
their search attributes.

The application supervises a named Continuum instance after
`ContinuumExampleOrders.Repo`, matching the required startup order for
Postgres-backed runtime pollers.

## Setup

```bash
cd examples/continuum_example_orders
docker compose up -d
mix deps.get
mix ecto.create
mix ecto.migrate
mix phx.server
```

The compose file starts Postgres and Jaeger. Continuum spans are exported to
Jaeger's OTLP HTTP endpoint at `http://localhost:4318`; open the Jaeger UI at
`http://localhost:16686`.

This example includes `opentelemetry`, `opentelemetry_api`, and
`opentelemetry_exporter` as runtime dependencies so traces are exported by
default. Applications that copy this layout are opting into those runtime deps.

## Observer

The Continuum Observer is mounted at:

```text
http://localhost:4000/admin/continuum
```

The example uses hardcoded basic auth credentials:

```text
username: admin
password: admin
```

The Observer stylesheet is served directly from Continuum's
`priv/static/observer.css` with a dedicated `Plug.Static` entry in the example
endpoint. Host apps may alternatively copy the file into their own
`priv/static` directory.

`ContinuumExampleOrders.SubscriptionFlow` opts into snapshots with
`snapshot_threshold: 2` to demonstrate the v0.4 per-workflow setting. Snapshots
remain opt-in; see `../../guides/snapshots.md` and
`../../bench/snapshot_bench.exs`.

The script starts one approved order in the `retail` namespace and one rejected
order in the `enterprise` namespace, then uses `Continuum.list_runs/1` and
`Continuum.set_attributes/3` to assert that namespace-scoped searches do not
cross tenants.

## Smoke Test

Run `PHX_SERVER=false mix run scripts/smoke_test.exs` after migrating to
check both decisions, a subscription and namespace isolation. It is safe to
repeat against the same database. Override `PGPORT`, `PGDATABASE`, `PGUSER`
and `PGPASSWORD` to use another local PostgreSQL instance.

## Payment webhook

Run the following command after migrating the example database. Stop any
other instance of the example app first so the script owns the engine.

```bash
PHX_SERVER=false mix run scripts/webhook_demo.exs
```

[PaymentFlow](lib/continuum_example_orders/payment_flow.ex) waits for
payment, cancellation or failure with one 15-minute deadline.
[PaymentWebhook.accept/3](lib/continuum_example_orders/payment_webhook.ex)
takes a verified event and a trusted run ID. It commits the receipt and
the `:paid` signal together. The demo simulates the provider locally.

The script pauses the workflow, delivers payment and kills the engine
after commit. It replays the webhook, rejects a conflicting amount and
expires the lease so the dispatcher can recover immediately. It checks
that exactly one receipt and one payment result exist, then retries once
more after completion. The new `payment_receipts` table belongs only to
this example application.

## Scheduled payment and crash recovery

After migrating the local example database, stop any other instance of the
example app so the script owns the workflow process. Run the demo from
`examples/continuum_example_orders` with PostgreSQL running.

```bash
PHX_SERVER=false mix run scripts/recovery_demo.exs
```

The script uses mock payments and generates a new order ID on every run.
It checks each step and exits with an error if the behavior changes.

1. `Continuum.schedule_at/4` schedules a [retail order](lib/continuum_example_orders/scheduled_order.ex)
   one second ahead. The regular schedule runner starts it.
2. [RetryingPayment](lib/continuum_example_orders/activities/retrying_payment.ex)
   raises on attempt one to simulate an outage. The worker retries and records
   a progress heartbeat and a successful capture on attempt two.
3. During fraud review the script kills only that order's engine with
   `Continuum.Test.crash!/2`. It expires the abandoned lease using a test
   helper to skip the normal wait. The dispatcher takes a new lease on the
   same run. Its journal still contains one payment capture.
4. A rejection signal triggers the refund compensation. The script checks
   the refund ID and confirms the journal contains one completed refund.

Use the printed run ID in Observer under `retail` to inspect the result.
In a real integration, pass a stable idempotency key to the payment provider
so a retry after an interrupted request cannot duplicate a charge.

## HTTP checkout

With `mix phx.server` running, use these requests for interactive checkout.

Start an order:

```bash
curl -s -X POST http://localhost:4000/orders \
  -H 'content-type: application/json' \
  -d '{"order_id":"o1","items":[{"sku":"sku_1","qty":1,"price":1200}]}'
```

Approve it using the returned `run_id`:

```bash
curl -s -X POST http://localhost:4000/runs/$RUN_ID/fraud-review \
  -H 'content-type: application/json' \
  -d '{"decision":"approved"}'
```

Reject the order to request a refund instead of shipping it.

```bash
curl -s -X POST http://localhost:4000/runs/$RUN_ID/fraud-review \
  -H 'content-type: application/json' \
  -d '{"decision":"rejected"}'
```

The `continuum_events` table will contain `compensation_scheduled` and
`compensation_completed` for the refund.

## Batch Demo

`ContinuumExampleOrders.BatchOrders` demonstrates parent/child fan-out. Start a
batch run from IEx or your own controller:

```elixir
Continuum.start(
  ContinuumExampleOrders.BatchOrders,
  %{
    "batch_id" => "b1",
    "orders" => [
      %{"order_id" => "o1", "items" => [%{"sku" => "sku_1", "qty" => 1, "price" => 1200}]},
      %{"order_id" => "o2", "items" => [%{"sku" => "sku_2", "qty" => 2, "price" => 900}]},
      %{"order_id" => "o3", "items" => [%{"sku" => "sku_3", "qty" => 1, "price" => 2200}]}
    ]
  },
  instance: :continuum_example_orders
)
```

Use the Observer to find the child run ids, then send each child its
`:fraud_review` signal. Cancelling the batch cascades to any in-flight child
orders.

## Subscription Demo

`ContinuumExampleOrders.SubscriptionFlow` demonstrates `continue_as_new` for a
bounded subscription loop. Each run bills one cycle, waits on a short timer, and
continues as a fresh run until `max_cycles` is reached. The smoke script starts a
two-cycle subscription and asserts the root run journals
`run_continued_as_new`.

Manual crash-resume check:

1. Start an order and leave it waiting for fraud review.
2. Stop the BEAM while the run is suspended.
3. Restart `mix phx.server`.
4. Send the fraud-review signal.
5. Inspect `continuum_events` and verify the run replays and completes.

Manual cluster smoke:

1. Form two distributed Erlang nodes that both run this app and share the
   example Postgres database.
2. Start an order on node A and leave it waiting for fraud review.
3. Send the fraud-review signal from node B.
4. Confirm the run wakes and completes, then repeat by stopping node A and
   verifying node B resumes after the lease TTL.
