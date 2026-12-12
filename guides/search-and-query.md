# Search and Query

## Named workflow queries

Use `set_query/2` inside a workflow to expose business state. Each call
returns `:ok`. The most recent assignment before replay completes, suspends
or continues wins. Assignments from an `after` block are ignored while the
workflow unwinds a suspension or continuation.

```elixir
defmodule MyApp.OrderReview do
  use Continuum.Workflow

  def run(_order) do
    set_query(:order_status, :awaiting_fraud_review)
    decision = await(signal(:fraud_review))
    set_query(:order_status, decision)
    {:ok, decision}
  end
end

{:ok, id} = Continuum.start(MyApp.OrderReview, %{}, namespace: "retail")
{:ok, :awaiting_fraud_review} = Continuum.query(id, :order_status, namespace: "retail")
```

The answer describes a single run at its committed history. A signal in the
mailbox changes the answer only after the workflow consumes it. Query the
successor ID explicitly after a continuation. A missing assignment returns
`{:error, :query_not_found}` and an assigned `nil` returns `{:ok, nil}`.
Authorize readers in the host application and pass the expected namespace.
A namespace mismatch returns `{:error, :not_found}`.

Replay uses the run's pinned workflow version and stops at pending effects.
It never starts the engine, dispatches activities or writes answers to the
journal. Use deterministic expressions for query values. They run during
ordinary execution too. Replay cannot sandbox arbitrary Elixir code.
Adding a query changes the version hash. Keep the original module available
for older runs or queries can fail with `:unknown_version`.

| Option | Default | Maximum |
|---|---:|---:|
| `:timeout_ms` | 2,000 | 5,000 |
| `:max_events` | 2,000 | 10,000 |
| `:max_history_bytes` | 8 MiB | 16 MiB |
| `:max_payload_bytes` | 64 KiB | 1 MiB |

A compatible snapshot counts toward the history byte budget. Set
`snapshot: false` to replay the full history. The payload limit also applies
to the input and answer. A failed or interrupted replay returns an error
such as `:replay_drift`, `:replay_failed` or `:replay_timeout` without
returning a partial answer.

If a partition was dropped, replay needs a compatible snapshot that covers
the missing prefix. A gap in the sequence or a completed or failed run that
stops at a pending effect returns `{:error, :incomplete_history}`. A cancelled
run may still show a recorded wait. Retain the events
or a complete snapshot for as long as clients need to query the run.

## Search attributes

Continuum stores operator-facing metadata on `continuum_runs.attributes`, a JSONB
map set when a run starts or updated later by surrounding application code.
On SQLite the column holds JSON text; see the [SQLite guide](sqlite.md) for the
attribute filters it supports.

```elixir
{:ok, run_id} =
  Continuum.start(MyApp.OrderFlow, %{order_id: "ord_123"},
    attributes: %{region: "eu", order_type: "subscription"}
  )

:ok = Continuum.set_attributes(run_id, %{customer_tier: 4})
```

Attributes are not journaled workflow history. They are metadata for dashboards,
operators, and application read paths, and workflow code cannot read them during
replay.

## Structured Queries

Use `Continuum.list_runs/1` with a closed `:where` spec:

```elixir
{:ok, page} =
  Continuum.list_runs(
    where: [
      {:eq, :state, :suspended},
      {:eq, [:attributes, "region"], "eu"},
      {:gte, :started_at, ~U[2026-06-01 00:00:00Z]}
    ],
    order_by: {:desc, :started_at},
    cursor: nil,
    per_page: 50
  )
```

Supported run fields are `:id`, `:run_id`, `:state`, `:workflow`, `:started_at`,
`:completed_at`, `:parent_run_id`, `:continued_from_run_id`, and `:correlation_id`.
For direct children, use `where: [{:eq, :parent_run_id, parent_id}]`. For a
continuation chain, filter on its `:correlation_id`. To find the immediate
successor of a specific run, filter on `:continued_from_run_id`. Each query
uses the selected namespace. Use `{:eq, :completed_at, nil}` for runs without
a completion timestamp or `:neq` for those with one.

Supported operators are `:eq`, `:neq`, `:lt`, `:lte`, `:gt`,
`:gte`, and `:in` for run fields. Attribute filters support `:eq` and `:neq` on
paths like `[:attributes, "region"]`.

`per_page` is capped at 100. Pass `page.next_cursor` as the next call's `cursor`;
the cursor is `nil` on the final page. Ordering always includes run id as a
stable tie-breaker. `Continuum.get_run/2` loads a single run by id.

## Indexing

The v0.5 migration adds a GIN index on `continuum_runs.attributes`. Attribute
updates merge JSON-encodable map data into the existing metadata and do not append
events.
