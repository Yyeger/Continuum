# Idempotent ingress

External callers and brokers commonly retry requests. Continuum can bind those
retries to one durable workflow start and one signal mailbox entry.

Use nonempty UTF-8 strings of at most 255 bytes without NUL characters for
start keys and signal delivery IDs. The unique APIs reject absent or invalid
keys before writing. Use `Continuum.start/3` and `Continuum.signal/4` for
unkeyed operations.

## Unique starts

Use a stable key from the upstream request:

```elixir
{:ok, run_id, status} =
  Continuum.start_unique(OrderWorkflow, order,
    namespace: "orders",
    idempotency_key: "checkout:#{order.id}"
  )
```

`status` is `:started` for the caller that inserted the run and `:existing` for
all retries. Keys are scoped by namespace and workflow and remain attached to
the root run for its full lifetime. `Continuum.start/3` also accepts
`:idempotency_key`, returning `{:error, {:already_started, run_id}}` on conflict.

If you supply a run ID that a local workflow process already owns,
`start_unique/3` returns `{:error, :already_exists}`. Omit the run ID and
reuse the idempotency key to retry a start.

## Atomic application transactions

Use `Continuum.Multi.enqueue/5` when the business record and workflow must
commit together. The selected Continuum instance must use the transaction's
repo and a durable journal (PostgreSQL or SQLite). On SQLite, run the
transaction as `Repo.transaction(multi, mode: :immediate)` or configure the
repo's `default_transaction_mode: :immediate`; see the [SQLite guide](sqlite.md).

```elixir
Ecto.Multi.new()
|> Ecto.Multi.insert(:order, Order.changeset(%Order{}, params))
|> Continuum.Multi.enqueue(:workflow, OrderWorkflow,
  fn %{order: order} -> %{order_id: order.id} end,
  fn %{order: order} ->
    [namespace: "orders", idempotency_key: "order:#{order.id}"]
  end)
|> Repo.transaction()
```

The `:workflow` change is `%{run_id: id, status: :enqueued | :existing}`. Input
and options can be computed from earlier Multi changes. Namespace, attributes,
trace context, and the selected workflow version are preserved. A duplicate
returns the original root ID without changing the original input; other Multi
steps still execute and need their own business uniqueness constraints.

No engine starts inside the transaction. A committed run is unleased until a
dispatcher claims it, so keep a dispatcher enabled for the repo. Transaction
isolation prevents other connections from claiming an uncommitted run.
Rollback removes both the new run and its ingress reservation. Once committed,
dispatch can recover the run even if the process that submitted the Multi dies.
Do not call the dispatcher yourself inside the transaction.

## Unique signals

Pass the message or request ID supplied by the transport:

```elixir
{:ok, status} =
  Continuum.signal_unique(run_id, :payment_received, payment,
    "payments:#{payment.event_id}"
  )
```

`status` is `:delivered` or `:duplicate`. Delivery IDs are scoped to the
logical workflow chain and signal name, so the same signal remains idempotent
when the workflow has continued as new, even after its predecessor is archived.

## Transactional signals

Use `Continuum.Multi.signal/6` when the application must save a record and
deliver a signal together. For example, an approval endpoint can persist
the decision and resume the waiting workflow in one database transaction.

```elixir
Ecto.Multi.new()
|> Ecto.Multi.insert(:approval, approval_changeset)
|> Continuum.Multi.signal(
  :notify,
  fn %{approval: row} -> row.run_id end,
  :approved,
  fn %{approval: row} -> %{reviewer: row.reviewer_id} end,
  namespace: "reviews",
  delivery_id: request_id
)
|> Continuum.Multi.transaction(MyApp.Repo)
```

The Multi must run on the selected instance's durable repo. Supply
`:instance` for named instances. The run ID, payload and options can be
computed from earlier changes. The same delivery ID rules, namespace checks
and [signal contracts](signal-contracts.md) apply as for `signal_unique/5`.
A later failure rolls back the application write, signal and delivery ID.
A missing or terminal run fails the operation. This API targets existing runs.

On success the `:notify` change is `:delivered` or `:duplicate`. Delivery
means the mailbox accepted the message. The workflow can still be offline.
A duplicate does not suppress other Multi operations. Give the business
record its own unique key. To acknowledge retries after the workflow has
finished, check the committed record and reject conflicting payloads, as
in the [orders example](https://github.com/Yyeger/Continuum/tree/v0.12.0/examples/continuum_example_orders).

Use `Continuum.Multi.transaction/3` as the outer transaction for an immediate
local wake after commit. If the caller crashes after commit, the mailbox and
wake marker are already durable. A plain `Repo.transaction(multi)` also
commits atomically. Ecto does not provide a post-commit hook in that case.
PostgreSQL sends its notification at commit. Both databases use the
signal router's periodic catch-up scan to wake registered engines, which
can add a polling interval on SQLite. Keep the router and dispatcher running.
Keep PostgreSQL listening enabled for plain repo transactions.
On SQLite use `mode: :immediate` when calling the repo directly. The
Continuum wrapper selects it by default.
