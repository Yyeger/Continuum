# Continuum

**English** | [简体中文](https://github.com/Yyeger/Continuum/blob/main/README.zh-CN.md)

[![CI](https://github.com/Yyeger/Continuum/actions/workflows/ci.yml/badge.svg)](https://github.com/Yyeger/Continuum/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/continuum.svg)](https://hex.pm/packages/continuum)
[![Documentation](https://img.shields.io/badge/hexdocs-docs-8e44ad.svg)](https://hexdocs.pm/continuum)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://github.com/Yyeger/Continuum/blob/main/LICENSE)

**Continuum lets an Elixir function survive your application crashing halfway
through it.**

```elixir
def run(%{order_id: id, items: items}) do
  {:ok, validated} = activity Validation.check(items)
  {:ok, charge}    = activity Payments.charge(id, validated.total)

  # ─── kill -9 the entire VM right here ───

  {:ok, shipment}  = activity Fulfillment.ship(id)
  {:ok, %{charge: charge, shipment: shipment}}
end
```

At that middle line, the charge result is already committed to the journal.
A new VM picks up the run, executes `run/1` again from the top, reads the
recorded charge and carries on into `ship` without calling the gateway again.

An activity interrupted before its result is committed may run again, including
after an external payment succeeded. Pass an idempotency key to external systems
that support one. See the [idempotency guide](guides/idempotency.md).

Continuum is a durable execution engine — Temporal's programming model, but
OTP-native and Postgres-backed. No separate cluster service, no paid SaaS
dependency, no polyglot SDK. It lives in your application's supervision tree
and uses the database you already run — including SQLite, for applications
that run on a single node.

**Upgrading to v0.12.0?** Update your dependency requirements. A database
fully migrated to v0.11.x needs no further [schema changes](#database-upgrade).
Upgrade all workers before deploying workflows that use `await_any`.

## See it happen

`mix continuum.demo` is not a diagram. It runs that workflow against a real
Postgres, and then really kills the BEAM.

![Continuum surviving a hard crash mid-workflow](https://raw.githubusercontent.com/Yyeger/Continuum/main/dev/demo/continuum-demo.gif)

What you just watched, in order:

1. Start a checkout run.
2. `ChargeCard` executes and commits its result to the journal.
3. `:erlang.halt/1` — no graceful shutdown, no `terminate/2`, no cleanup.
4. Start a **brand new** VM.
5. Boot recovery and the dispatcher find a run leased by a node that no longer exists.
6. The workflow body runs again from its first line — and the charge does **not** happen again.
7. `ShipOrder` runs for the first time, and the run completes.

```bash
docker compose up -d              # Postgres on localhost:5433
mix continuum.demo                # phase 1: charge the card, then kill the VM
mix continuum.demo --resume       # phase 2: replay, ship, never re-charge
```

<details>
<summary>The same demo as plain text, if your client blocks GIFs</summary>

```text
$ mix continuum.demo

── phase 1 — a checkout that dies halfway through ────────────────────
[demo] starting checkout for order #123 (4200 cents)

[continuum] run ac7e3425 started
[workflow] checkout started
[continuum] activity scheduled: ContinuumDemo.ChargeCard.run
[continuum] run ac7e3425 suspended — waiting on durable work
[continuum] activity completed: ContinuumDemo.ChargeCard.run
[workflow] card charged pay_5b1a7dbe

[demo] *** KILLING THE BEAM (erlang:halt/1, no shutdown, no cleanup) ***
[demo] the shipment has not been scheduled — the charge is already journaled


$ mix continuum.demo --resume

── phase 2 — a brand new VM picks the run back up ────────────────────
[continuum] found run ac7e3425 in state=suspended, leased by a node that no longer exists

── continuum_events for run ac7e3425 ─────────────────────────────────
   0  18:09:44.495  workflow_log          %{message: "checkout started", ...}
   1  18:09:44.498  activity_scheduled    %{mfa: {ContinuumDemo.ChargeCard, :run, ...}}
   2  18:09:45.488  activity_completed    %{mfa: {ContinuumDemo.ChargeCard, :run, ...}}
   3  18:09:45.505  workflow_log          %{message: "card charged pay_5b1a7dbe", ...}

[demo] the charge is already journaled, so replay will not re-run it

[continuum] dispatcher claimed 1 orphaned run(s) — lease had expired
[continuum] run ac7e3425 resumed — replaying its journal from event 0
[continuum] activity scheduled: ContinuumDemo.ShipOrder.run
[continuum] activity completed: ContinuumDemo.ShipOrder.run
[workflow] order shipped ship_c66c1cbb
[continuum] run ac7e3425 completed

[demo] this VM took 1.2s to finish someone else's work

── verdict ───────────────────────────────────────────────────────────
  ✓ card charged exactly once — 1 CHARGE line(s) in the ledger
  ✓ order shipped exactly once — 1 SHIP line(s) in the ledger
  ✓ replay stayed silent — this VM printed 1 workflow log line, not the 3 in the journal
  ✓ the whole function body ran again, harmlessly — run/1 executed twice;
    its side effects executed once each

The function survived the VM dying halfway through it.
```

</details>

The demo's activities append to `tmp/continuum_demo/ledger.log`, which stands in
for the outside world. That file, not the log lines, is the actual claim:

```text
2026-08-26T18:09:45.486Z  CHARGE  order=123 payment=pay_5b1a7dbe cents=4200
2026-08-26T18:10:07.132Z  SHIP    order=123 shipment=ship_c66c1cbb
```

One `CHARGE`. `ChargeCard` deliberately declares **no** idempotency key, so
nothing deduplicated a second call to the gateway — there was no second call.

Run `mix continuum.demo --observer` in a second terminal to watch the same
journal fill in through the Observer LiveView while it happens, and
`mix continuum.demo --help` for the rest. The workflow, the activities, and the
kill switch are about 150 lines in [`dev/demo/`](https://github.com/Yyeger/Continuum/tree/main/dev/demo).

## Why this works

`run/1` is a pure function of its journal. Every effect — `activity`,
`await signal`, `timer`, `Continuum.now/0`, even `Continuum.log/2` — goes through
one bridge that either **replays** the recorded result sitting at the current
cursor, or **suspends** the run to go produce a new one. Re-executing the body
from the top is therefore free of side effects right up to the point where
history ends.

That only holds if the code *between* effects is deterministic, so Continuum
does not ask you to be careful about it. A compile-time AST scanner rejects
`DateTime.utc_now/0`, `:rand.uniform/0`, `:ets.*`, `send/2`, `File.*`, `Logger.*`
and friends inside workflow code, each with a remediation hint naming the
replacement. Every cursor position also carries a structured identity
(`{kind, module, function, line, hash, ordinal}`), so editing a workflow under a
run that is mid-flight raises a loud `Continuum.ReplayDriftError` instead of
silently taking a different branch than the one that was journaled.

PostgreSQL stores the journal, leases, timers and signals. Each engine writes
under its current lease token. Once another node takes over, the old engine's
writes fail. Single-node deployments can use SQLite with the same lease checks.

## What you get

- **Straight-line code.** Express orchestration as ordinary Elixir control
  flow with `case`, `with` and comprehensions. Use `activity/2` for external
  work and `await signal` or `timer` to wait for events or deadlines.
- **Deterministic replay.** A run re-executes from the top on every wake.
  If an effect no longer matches the recorded operation at that point,
  Continuum raises `Continuum.ReplayDriftError`.
- **Your existing infrastructure.** Continuum runs in your application's
  OTP supervision tree and uses PostgreSQL or, on a single node,
  [SQLite](guides/sqlite.md).

**Deliberately out of scope:** polyglot SDKs, cross-language activities, a
separate cluster service, and Kubernetes operators.

## Quickstart

For a runnable example from this checkout, try a review workflow with a
local SQLite file. It starts an order, reads its status, sends an approval
signal and checks the result.

```bash
mix deps.get
mix run examples/sqlite_quickstart.exs
```

In your own app, put external work in activities. This example assumes
your app provides `Validation`, `Payments` and `Fulfillment`. The workflow
exposes its review decision as a [named query](guides/search-and-query.md#named-workflow-queries).

```elixir
defmodule MyApp.OrderFlow do
  use Continuum.Workflow, version: 1

  def run(%{order_id: id, items: items}) do
    {:ok, validated} = activity Validation.check(items)

    {:ok, charge} =
      activity Payments.charge(id, validated.total),
        retry: [max_attempts: 5, backoff: :exponential],
        compensate: {Payments, :refund, [id]}

    set_query(:review, :pending)
    decision = await(signal(:fraud_review, timeout: hours(24)))
    set_query(:review, decision)

    case decision do
      :approved -> activity Fulfillment.ship(id)
      :rejected ->
        compensate(charge)
        {:error, :fraud_rejected}

      :timeout -> activity Fulfillment.ship(id)
    end
  end
end
```

```elixir
order = %{order_id: "o1", items: [%{sku: "A1", qty: 1}]}
{:ok, run_id} = Continuum.start(MyApp.OrderFlow, order)

# from anywhere — durable mailbox, survives restarts
:ok = Continuum.signal(run_id, :fraud_review, :approved)

# In a test or synchronous script, wait for the result.
{:ok, %{state: :completed, result: result}} = Continuum.await(run_id, 30_000)
{:ok, :approved} = Continuum.query(run_id, :review)
```

Before the first `set_query/2`, the query returns `{:error, :query_not_found}`.
After you send a signal, the answer changes when the workflow consumes it
and calls `set_query/2` again.

## Installation

Continuum supports Elixir 1.19 and 1.20. CI tests Elixir 1.19 with OTP 27
and PostgreSQL 14, and Elixir 1.20 with OTP 28 and PostgreSQL 17 or OTP 29
and PostgreSQL 18.

Add Continuum and a Postgres driver to your dependencies:

```elixir
def deps do
  [
    {:continuum, "~> 0.12.0"},
    {:postgrex, "~> 0.23.1"}
  ]
end
```

Point Continuum at your repo:

```elixir
# config/config.exs
config :continuum, repo: MyApp.Repo, journal: Continuum.Runtime.Journal.Postgres
```

**Running on one node?** You can add `{:ecto_sqlite3, "~> 0.25"}`, use an
`Ecto.Adapters.SQLite3` repo and set `journal: Continuum.Runtime.Journal.SQLite`.
See the [SQLite guide](guides/sqlite.md) for recommended settings.

For a **fresh installation** on either database, generate the initial
migration and verify the setup. The installer prints the settings for your
adapter and preserves existing migrations. If you already have Continuum
tables, follow the [upgrade steps](#database-upgrade).

```bash
mix deps.get
mix continuum.install --repo MyApp.Repo
mix ecto.create -r MyApp.Repo  # Only if the database doesn't exist
mix ecto.migrate -r MyApp.Repo
mix continuum.doctor --repo MyApp.Repo
```

Doctor checks the default repo, durable journal, schema, lease counter,
activity executor dependencies and pinned workflow versions. For a named runtime use
`mix continuum.doctor --named --repo MyApp.BillingRepo` to check its database
and versions separately from the default instance configuration. Both the
installer and the upgrade generator follow Ecto's repository directory.

Add Continuum's runtime children to your supervision tree, **after** your repo:

```elixir
def start(_type, _args) do
  children =
    [
      MyApp.Repo,
      {Phoenix.PubSub, name: MyApp.PubSub}
    ] ++
      Continuum.children() ++
      [MyAppWeb.Endpoint]

  Supervisor.start_link(children, strategy: :one_for_one, name: MyApp.Supervisor)
end
```

## Database upgrade

**From a fully migrated v0.11.0 database**, update dependencies only.
Change any direct Postgrex constraint to `~> 0.23.1`. If you use LiveView
or Plug, the minimum versions are 1.2.17 and 1.21.0 respectively.
Run `mix deps.get` and `mix hex.audit`, then review
[Plug's new request size defaults](https://hexdocs.pm/plug/1.21.0/changelog.html).

**Stop workers and writers before applying schema changes.** If the database
is on v0.9.x or v0.10.0, use the current generator to apply both migrations
in order on PostgreSQL or SQLite. Replace `0.9.3` with the version you're
upgrading from in the **first** command only. Use your repo throughout.
The second step always takes `--from 0.11.0` because it starts from the
schema produced by the calendar migration.

```bash
# Add calendar schedules while preserving existing interval cursors.
mix continuum.gen.migration --from 0.9.3 --repo MyApp.Repo
mix ecto.migrate -r MyApp.Repo

# Add run and activity result identities and repair child ownership.
mix continuum.gen.migration --from 0.11.0 --repo MyApp.Repo
mix ecto.migrate -r MyApp.Repo
mix continuum.doctor --repo MyApp.Repo
```

If you already applied the calendar migration, start with the second step.
Fresh installations include both changes. Upgrade all runners before
enabling cron. See the [upgrade guide](guides/schedules.md#upgrade-an-existing-installation)
for older databases, partially applied upgrades and rollback instructions.

## Features

### Deterministic replay

- Keep the code between workflow effects deterministic. A **compile-time
  AST scanner** rejects known non-deterministic calls
  (`DateTime.utc_now`, `:rand.*`, `:ets.*`, `Process.send`, `Kernel.apply`, …)
  with remediation hints. Helper modules opt in via `use Continuum.Pure` or a
  `config :continuum, trusted_modules: [...]` allowlist.
- Use `Continuum.now/0`, `Continuum.today/0`, `Continuum.uuid4/0` and
  `Continuum.random/0` for values that replay reads from the journal.
  See the [determinism rules](guides/determinism-rules.md) for when to
  use `Continuum.side_effect/1`.

### Durable execution

- **Postgres journal** with lease + fencing-token CAS on every write. A stolen
  lease produces a write failure and terminates the stale engine — it never
  corrupts history.
- **SQLite journal** for single-node deployments, with the same fencing and
  replay semantics on an `ecto_sqlite3` repo. Clustering and event partitions
  remain PostgreSQL features.
- **Activity execution** through the built-in worker pool by default, or an
  optional `Continuum.Oban` executor for teams that already operate Oban.
  Continuum keeps retry/timeout policy, idempotency, and fencing-token commits
  in its own durable task table either way.
- **Activity progress.** With `context: true`, use
  `Continuum.Activity.Context.heartbeat/2` to record progress. Set
  `heartbeat_timeout` below the attempt timeout to retry stalled work
  according to the activity's retry policy.
- **Durable timers and signals.** PostgreSQL uses `LISTEN` and `NOTIFY`
  for wakeups. SQLite wakes local engines after commit. Both journals
  record which side won a signal/timeout race.
- **Payment webhooks.** [Save a payment and deliver its signal](guides/idempotent-ingress.md#transactional-signals)
  in one transaction. Use [`await_any`](guides/signal-contracts.md#waiting-for-several-signals)
  to wait for payment, failure or cancellation with a single deadline.
  Try the [orders demo](https://github.com/Yyeger/Continuum/tree/v0.12.0/examples/continuum_example_orders#payment-webhook).
- **Crash survival.** Kill the engine pid mid-flight; the dispatcher re-leases
  the run and replay completes from the journaled history. Boot-time recovery
  rescues orphaned runs, tasks, and timers without stealing live remote leases.
- **Cross-run idempotency.** A later task with the same activity module
  and idempotency key reuses the committed result. Pass the same key to
  the external service to cover a crash before that commit.

### Workflow composition

- **Sagas / compensation** — attach `compensate:` to an activity, then
  `compensate/1` or `compensate_all/0` to roll back completed work in
  deterministic LIFO (or parallel) order.
- **Parent/child workflows** — `await child Mod.run(input)`, `start_child/3`,
  and `await_child/1` for durable fan-out/fan-in.
- **`continue_as_new/1`** starts a successor with fresh history. Pass a
  `ChildRef` in the new input to await a child that already finished.
  [Manual retries](guides/retention-pruning.md) check inherited references
  before repeating an activity and return `:missing_child_history` if a
  required result is gone.
- **Workflow versioning** — journaled `Continuum.patched?/1` markers for safe
  in-place edits, and content-addressed `(workflow, version_hash)` dispatch that
  leaves a run suspended when code is missing rather than replaying through
  changed logic. A node with the matching version can safely resume it later.

### Workflow schedules

- **Schedule work in a transaction.** With `Continuum.Multi.schedule_at/6`, an
  invoice and its payment reminder commit together. The runner can dispatch
  the reminder after commit. Rolling back the invoice also rolls back the reminder.
- **Recover missed occurrences.** `Continuum.Schedules.backfill/4` previews up to
  100 historical slots and queues missing occurrences with `execute: true`.
  Retrying preserves existing run IDs and the next scheduled occurrence.

Use `Continuum.schedule_cron/4` to invoice at 09:00 on the first day of each
month in Rome. Configure an IANA timezone database in the host for non-UTC
schedules.

```elixir
Continuum.schedule_cron(MyApp.Invoice, %{account: "A123"}, "0 9 1 * *",
  time_zone: "Europe/Rome", overlap: :skip, missed: :catch_up)
```

Nonexistent local minutes are skipped. Repeated minutes run once at the
earlier instant. UTC intervals keep their original cadence. The runner
rechecks ownership before starting a workflow so a stale runner cannot
dispatch a cancelled occurrence. See the [scheduling guide](guides/schedules.md).

### Operations & observability

- **`Continuum.Observer`** — an optional Phoenix LiveView with a runs index, a
  decoded per-run event timeline, and operator actions for cancelling a run and
  injecting a signal.
- **`Continuum.OpenTelemetry`** — an opt-in bridge that turns Continuum
  telemetry into `run_attempt`/`activity_attempt` spans, linked back through a
  persisted W3C `traceparent`.
- **24+ documented telemetry events** under the `[:continuum, …]` prefix.
- **Operator tooling.** Inspect the database with `mix continuum.audit`
  and preview [history cleanup](guides/retention-pruning.md) with
  `mix continuum.runs.prune`. On PostgreSQL, manual retries, pruning and
  chain archival require `READ COMMITTED` isolation.

### Multi-tenancy & clustering

- **Named multi-instance runtimes** via `Continuum.children(name:, repo:)`, each
  bound to its own Ecto repo.
- **Namespaces.** The host authorizes access. Pass `namespace: "tenant-a"`
  when reading, signalling, cancelling or awaiting a run to reject mismatches
  with `{:error, :not_found}`. Without it, run IDs are global within an instance.
- **Search attributes and structured queries** — `attributes:` /
  `Continuum.set_attributes/3` plus `Continuum.list_runs/1,2`.
- **[Named workflow queries](guides/search-and-query.md#named-workflow-queries).**
  `Continuum.query(run_id, :review)` reads the last `set_query/2` value
  through bounded, read-only replay of one run. Query a successor by its
  own ID. A durable `Continuum.await/3` follows recorded
  continuations and rejects a replacement that reuses the original ID.
- **Cluster-aware wake routing** over `:pg` for cross-node wakeups. The Postgres
  lease and fencing token remain the sole authority for writes.

### Testing

`Continuum.Test` provides an in-memory journal for fast unit tests, Postgres
helpers for integration tests, signal/timer injection, golden-history replay,
and an opt-in paranoid re-replay mode that catches divergence.

## Parent/child example

```elixir
defmodule MyApp.BatchFlow do
  use Continuum.Workflow, version: 1

  def run(%{orders: orders}) do
    orders
    |> Enum.map(fn %{order_id: id} = order ->
      start_child(MyApp.OrderFlow, order, id: id)
    end)
    |> Enum.map(fn ref -> await_child(ref) end)
  end
end
```

## Observer

Select **retail** in the [orders example](https://github.com/Yyeger/Continuum/tree/main/examples/continuum_example_orders)
and click **Suspended** to find orders waiting for a signal. Open a run to
see its timeline, activity attempts, parent, children and continuations.

![Retail orders filtered by namespace in the Observer](https://raw.githubusercontent.com/Yyeger/Continuum/main/dev/ui.png)

| Task | Read-only access | Operator access |
| --- | --- | --- |
| Inspect a run | Timeline, execution tree, replay | Also send a signal or cancel |
| Review failed work | Inspect attempts and progress | Also preview and confirm a retry |
| Manage schedules | Upcoming starts and backfill previews | Also pause and resume |
| Review instance health | Findings for global admins | Also preview and confirm repairs |

![Upcoming orders and a subscription schedule in dark mode](https://raw.githubusercontent.com/Yyeger/Continuum/main/dev/observer-schedules.png)

The host authenticates the user. Restrict the mount to authorized namespaces
or narrow access per user in a LiveView `on_mount` hook. Global health is
available only with unrestricted namespace access.

```elixir
import Continuum.Observer.Router

scope "/admin" do
  pipe_through [:browser, :authenticate_admin]

  continuum_observer "/continuum",
    instance: :myapp_continuum,
    namespaces: ["retail", "enterprise"],
    read_only: true
end
```

To see the UI locally, run the crash demo's read-only Observer node:

```bash
docker compose up -d
mix continuum.demo --observer     # http://localhost:4000/continuum
```

Leave it running in one terminal and drive `mix continuum.demo` /
`mix continuum.demo --resume` in another: the run appears, stalls with a dead
node's lease on it, and then completes under a different owner. That pane starts
no dispatcher, so it watches rather than resuming the run itself. See
[`guides/observer.md`](https://github.com/Yyeger/Continuum/blob/main/guides/observer.md) for production mount instructions.

## Documentation

Full docs are published on [HexDocs](https://hexdocs.pm/continuum). The guides
cover the entire surface:

- *Your first workflow*
- *Activities, retries, and idempotency* · *Oban activity executor*
- *Determinism rules and replay drift*
- *Sagas and compensation* · *Child workflows* · *Long-running workflows*
- *Patching workflows* · *Workflow versioning*
- *Multi-instance Continuum* · *Clustering* · *Namespaces* · *SQLite*
- *Search attributes and structured queries*
- *Operations* · *Auditing* · *Observer* · *Observability (OpenTelemetry)* ·
  *Snapshots*

See [`examples/continuum_example_orders`](https://github.com/Yyeger/Continuum/tree/main/examples/continuum_example_orders)
for a Phoenix app exercising activity → signal/timeout → compensation,
parent/child batches, `continue_as_new`, per-workflow snapshots, namespaces,
the Observer, and OpenTelemetry.

For databases predating v0.11.0, follow the [schema upgrade](guides/schedules.md#upgrade-an-existing-installation).
The [migration guides](https://github.com/Yyeger/Continuum/tree/main/guides/migrations)
cover earlier releases.

## Status

Continuum is **v0.12.0 (pre-1.0)**. The durable engine, determinism enforcement,
workflow composition, observability, and clustering surface are implemented and
covered by tests, including crash-resume, lease-fencing races, and
property-based replay. APIs may still change before 1.0 — pin to a specific
`0.x` in production. See [`CHANGELOG.md`](https://github.com/Yyeger/Continuum/blob/main/CHANGELOG.md) for release history.

## Development

A `docker-compose.yml` brings up Postgres for local development and tests.

```bash
mix deps.get
docker compose up -d                  # Postgres on localhost:5433
mix compile --warnings-as-errors
mix test                              # unit + integration suite
mix test.cluster                      # real :peer cluster tests (run separately)
mix format
mix continuum.demo --help             # the crash-recovery demo
```

## License

Copyright 2026 The Continuum Authors. (yyeger)

Licensed under the [Apache License, Version 2.0](https://github.com/Yyeger/Continuum/blob/main/LICENSE).
