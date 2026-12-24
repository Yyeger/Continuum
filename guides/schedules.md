# Workflow schedules

Create a workflow run at a durable UTC timestamp:

```elixir
{:ok, schedule_id} =
  Continuum.schedule_at(MyApp.InvoiceReminder, %{invoice_id: invoice.id}, run_at,
    namespace: "billing",
    attributes: %{invoice_id: invoice.id}
  )
```

The schedule stores its workflow version, input, namespace, attributes, and a
preallocated run ID. The schedule runner claims due rows in bounded pages.
Retries after a node or process crash converge on that same run ID, so one
scheduled occurrence cannot create multiple workflow runs.
Each claim increments the attempt number. The runner must still own that
attempt when it commits the run, its initial lease and the schedule's
`started` state together. If another runner reclaims the occurrence, a
delayed attempt cannot create a run or change the newer attempt's outcome.
UTC timestamps may use whole seconds, milliseconds or microseconds. Continuum
pads missing fractional digits when writing the schedule.

When you call `Continuum.drain/1`, that runtime stops accepting new schedule
polls. Drain waits for each in-flight batch to finish. The runner returns
unstarted occurrences with their original due time and retry budget so a
ready peer can claim them immediately. A batch stalled past the drain deadline
counts toward `abandoned_claim_count` and leaves readiness `:degraded`.
If the node stops then, a peer can recover stale claims after 30 seconds.

If you supply `:run_id`, choose a fresh UUID. During dispatch and drain,
recovery checks a surviving run's ingress key, namespace, workflow, version
and input. A conflict goes back to a ready runner during drain and fails
on dispatch. Reserve the `schedule:<schedule_id>` key for the runner.

After archival or pruning removes the root, its retained ingress key can
still prove that the occurrence started. The key must match the namespace,
workflow, schedule ID and run ID. Recovery can then finish even when the
original workflow version or input is no longer readable. A live continuation
still counts toward the definition's overlap policy.

Inspect or cancel a schedule before dispatch starts:

```elixir
{:ok, schedule} = Continuum.Schedules.get(schedule_id)
:ok = Continuum.Schedules.cancel(schedule_id)
```

## Commit a reminder with the invoice

When creating an invoice also creates a payment reminder, put both operations
in the same transaction. The schedule runner can see the reminder after commit.
A later failure rolls back the invoice and reminder together.

```elixir
multi =
  Ecto.Multi.new()
  |> Ecto.Multi.insert(:invoice, changeset)
  |> Continuum.Multi.schedule_at(:reminder, MyApp.InvoiceReminder,
    fn %{invoice: invoice} -> %{invoice_id: invoice.id} end,
    fn %{invoice: invoice} -> invoice.remind_at end,
    namespace: "billing"
  )

{:ok, %{invoice: invoice, reminder: schedule_id}} = Repo.transaction(multi)
```

Use the repo belonging to the chosen durable instance. On SQLite call
`Repo.transaction(multi, mode: :immediate)`. The due time is a UTC
`DateTime`. Options may also be computed from prior changes. A caller-supplied
`:id` gives the schedule a stable identifier. A duplicate ID fails the Multi,
so handle transaction retries according to the application's uniqueness rules.

## Scope operations to a namespace

Pass the namespace your application has authorized when inspecting or changing
a schedule by ID. For example, a billing operator can cancel a pending schedule
with `Continuum.Schedules.cancel(schedule_id, namespace: "billing")`. The
database checks the namespace and pending state in the same update.

The same option applies to `get/2`, `get_recurring/2`, `pause_recurring/2`,
`resume_recurring/2`, `list_recurring/1`, and `list_occurrences/2`. A missing
or mismatched record returns `{:error, :not_found}` on single-record operations.
Lists return an empty page when nothing matches. Omit `:namespace` for global
access, or pass a nonempty string to enable the guard. An explicitly invalid
value, including `nil`, returns `{:error, {:invalid_namespace, value}}`.

## When a start keeps failing

A schedule whose run cannot be started — most often because no node has its
workflow version loaded — is returned to `scheduled` with the failure recorded in
`last_error`, and its next attempt is delayed by an exponential, jittered backoff
that grows from five seconds to five minutes. After twelve attempts the schedule
moves to the terminal `failed` state, stops consuming a claim slot, logs, and
emits `[:continuum, :schedule, :failed]`.

An unreadable input follows the same backoff policy. Other occurrences in the
batch still start. `Schedules.get/2` exposes the recorded error and returns
`input: nil, input_error: :undecodable` when this node cannot decode the input.

Failed schedules are actionable findings in `Continuum.Health`:

```elixir
{:ok, report} = Continuum.Health.report()
report.schedules.failed_count
report.schedules.failed
```

They make the overall report `:degraded` until acknowledged, the same as an
activity dead letter. Deploy the missing version and create a new schedule; a
terminal schedule is never retried automatically.

## Upgrade an existing installation

Fresh installations include the current schema. A fully migrated v0.11.0
database needs no migration for v0.11.1. On PostgreSQL and SQLite, apply
only the missing steps below. Stop workers and writers during migration. An
older worker can still hand a new lease to a process from a previous start.

**If your database predates v0.11.0**, apply the calendar migration first.
For example, from v0.10.0 run

```bash
mix continuum.gen.migration --from 0.10.0 --repo MyApp.Repo
mix ecto.migrate
```

Substitute your installed version if upgrading from v0.9.0 through v0.9.6
or from v0.8.5 on PostgreSQL.
A fresh schema and the PostgreSQL `--from 0.8.1` generator include these
columns already. Existing interval definitions keep their exact UTC cursors
and cadence. The migration adds the cron expression, time zone and generation
error to each definition. Workflow journals and snapshots remain unchanged.

**If the calendar migration is in place but run and activity result identities
are missing**, apply the identity migration with `--from 0.11.0`.
The migration moves completed children from earlier
parent runs to the current successor when the recorded continuation links
lead to a single tip in the same namespace. It leaves ambiguous or broken
links unchanged.

```bash
mix continuum.gen.migration --from 0.11.0 --repo MyApp.Repo
mix ecto.migrate
mix continuum.doctor --repo MyApp.Repo
```

The migration assigns a fresh identity to each existing run. Allow time for
the database to write the run table. New cached activity results record
their originating task ID. Existing results keep their previous ownership
checks because the migration cannot reliably reconstruct that ID.

If you already applied an unreleased version of this migration that only
added the identity columns, copy the `WITH RECURSIVE lineage` statement
from the updated generator into a separate migration. Run it with workers
stopped. The statement can safely run again on repaired links.

The migration keeps existing SQLite identifiers unchanged. If an older
application supplied raw 16-byte UUIDs, the runner uses those exact bytes
for pending schedules and for recovery. When a raw ID and its textual
spelling both exist, use each record's original ID to address it.

**Upgrade all schedule runners before creating cron definitions.** Older
runners read only the legacy interval column and would treat a calendar rule
as a one-minute interval. Before rolling back, stop schedule writers and runners.
The calendar upgrade refuses to remove the new fields while any calendar
definitions exist, including paused definitions.

## Calendar schedules

To send an invoice at 09:00 on the first day of each month in Rome, use

```elixir
{:ok, definition_id} =
  Continuum.schedule_cron(MyApp.Invoice, %{account: "A123"}, "0 9 1 * *",
    time_zone: "Europe/Rome",
    overlap: :skip,
    missed: :catch_up,
    max_catch_up: 5,
    namespace: "billing"
  )
```

The `:time_zone` default is `"Etc/UTC"`. For other zones, configure a
`Calendar.TimeZoneDatabase` with IANA data in the host app. For example,
add `{:time_zone_info, "~> 0.7.15"}` to the host's dependencies and set

```elixir
config :elixir, :time_zone_database, TimeZoneInfo.TimeZoneDatabase
```

Use the same timezone database and release on every node. The optional
`:starts_at` is an inclusive **UTC** lower bound and defaults to now. The
first matching local minute at or after that instant becomes the cursor.
`Continuum.Schedules.get_recurring/2` returns the expression, time zone and
next UTC occurrence. Calendar definitions expose `every_ms: nil`.

### Expression format

The five fields are minute (0–59), hour (0–23), day of month (1–31), month
(1–12) and day of week (0–7, Sunday is 0 or 7). Use numeric values or
three-letter English month and weekday names. Each field accepts `*`,
comma-separated lists, ascending ranges such as `MON-FRI` and positive
steps such as `*/15` and `9-17/2`. When both day fields differ from `*`,
a match in either field is sufficient. For example, `0 9 1 * MON` runs on
Mondays and on the first of each month, once when both match.

Expressions are limited to 512 bytes. Search checks at most 4,392 days in
either direction, enough to span non-leap centuries. Invalid syntax and
impossible dates return `:invalid_cron_expression` and `:no_cron_occurrence`
respectively in an error tuple.

### Clock changes and occurrence identity

- **Skipped local minutes** generate no occurrence. In Rome, a rule for
  02:30 skips the spring transition date when clocks advance to 03:00.
- **Repeated local minutes** run once at the earlier UTC instant. On October
  27, 2024 in Rome, 02:30 runs at 00:30 UTC and has no second occurrence at
  01:30 UTC. This rule also applies during catch-up and historical backfills.
- **Timezone data updates** leave stored occurrences and the committed next
  UTC cursor unchanged. Subsequent matches use the currently configured
  rules. Backfills also calculate slots with current rules. An offset revision
  can therefore give a historical wall time a new UTC identity. Preview the
  range before executing it.
- **Missing timezone data** prevents creation. If a timezone lookup fails
  during generation, including a check for a repeated local minute, the runner
  pauses the affected definition and records `last_error`. Its UTC cursor
  stays in place. Restore timezone support on all nodes and resume the definition.
- **Downtime and overlap** use the same required policies and budgets as
  interval scheduling. Each occurrence is unique by definition ID and UTC
  instant. Coalescing chooses the latest due instant directly. Overlap skips
  record the UTC slot and consume the same budget as queued work.

Create schedules from your application or an activity, outside replayable
workflow code.

## Recurring UTC intervals

```elixir
{:ok, definition_id} = Continuum.schedule_every(MyApp.Reconcile, %{}, 60_000,
  starts_at: ~U[2026-10-01 12:00:00Z],
  overlap: :skip,
  missed: :catch_up,
  max_catch_up: 10,
  namespace: "billing")

{:ok, definition} = Continuum.Schedules.get_recurring(definition_id)
{:ok, page} = Continuum.Schedules.list_recurring(namespace: "billing", limit: 50)
{:ok, occurrences} = Continuum.Schedules.list_occurrences(definition_id, limit: 50)
:ok = Continuum.Schedules.pause_recurring(definition_id)
:ok = Continuum.Schedules.resume_recurring(definition_id)
```

Intervals measure elapsed milliseconds (minimum one second). The optional first
occurrence defaults to one interval from now. Only UTC DateTimes are accepted.
An interval ignores local clock changes and daylight saving time.

Both policies are required, so behavior after downtime is a deliberate choice:

| Policy | Behavior |
|---|---|
| `overlap: :allow` | Occurrences may execute simultaneously. |
| `overlap: :skip` | Record a `skipped` occurrence if earlier work is queued, starting, or has an active run in its continuation chain. |
| `missed: :catch_up` | Generate overdue occurrences oldest first, subject to the catch-up budget. |
| `missed: :skip` | Coalesce overdue times into the most recent due occurrence, then advance beyond now. Older omitted times do not create rows. |

Overlap checks follow the original schedule's ingress key, workflow and
namespace through continuations, including after the root is archived.
An unrelated workflow that reuses a run ID after pruning cannot suppress
a new occurrence or a backfill.

`max_catch_up` is 1–100 (default 10) per definition per poll. The runner batch
size also caps total generated occurrences across definitions. Skipped overlaps
consume budget. Pausing stops generation and retains the cursor; already queued
occurrences keep running. Resume applies the recorded missed policy. Cancel an
individual unstarted occurrence through `Schedules.cancel/2` when needed.

Definitions pin workflow version, input, namespace, attributes, and trace
context. Each occurrence has a unique `(definition_id, occurrence_at)`, its own
stable schedule ID, and a preallocated run ID. The definition cursor and new
occurrences commit in one transaction under a definition lock. A crash before
commit rolls both back; after commit the ordinary runner retries the same
occurrence rather than generating another run. `occurrence_at` remains the
logical UTC time even when `scheduled_at` changes for retry backoff.

Unknown versions use the bounded one-shot retry policy described above. An
occurrence that exhausts retries becomes `failed`; future occurrences retain
their own identity. Pause a definition while repairing a repeatedly missing
version. Deployment preflight and version cleanup include paused definitions
and pending occurrences, so code cannot be classified as unused merely because
no occurrence is running now.

Listing APIs return `Continuum.Page` and accept `cursor: page.next_cursor` for
continuation. Limits are 1–100 and pages are ordered by stable row ID. Definition
and occurrence inspection retains database state/policy strings; the existing
`Schedules.get/2` returns its documented atom state for individual occurrences.

## Backfill missed occurrences

A nightly reconciliation with `missed: :skip` coalesces missed intervals after
downtime. To run historical slots explicitly, preview the inclusive UTC range,
inspect which slots already exist, then submit the same range for execution.

```elixir
alias Continuum.Schedules

first = ~U[2026-11-01 00:00:00Z]
last = ~U[2026-11-07 23:59:59Z]
opts = [namespace: "billing"]

{:ok, %{mode: :preview, entries: slots}} = Schedules.backfill(definition_id, first, last, opts)
Enum.map(slots, &{&1.occurrence_at, &1.status})

{:ok, %{mode: :executed}} =
  Schedules.backfill(definition_id, first, last, [execute: true] ++ opts)
```

Each request covers at most 100 interval or cron slots. Split larger ranges into
smaller requests. The last timestamp must be at or before now and strictly
before the definition's next occurrence. The interval grid extends backward
from that cursor, including dates before definition creation if requested.
Calendar definitions use their current local rule and timezone database for
the same inclusive UTC range. An empty range between two slots yields an empty list.

Execution checks the current rows again and commits the batch atomically.
An existing slot in any state returns `:existing`. Missing slots become
`:scheduled` or, under the overlap policy, `:skipped`. With `overlap: :skip`,
outstanding work can cause the entire batch to be skipped. Otherwise the first
new slot can be scheduled and the remaining overlapping slots are recorded as
skipped. Retrying the same range preserves the rows and their run IDs.

The runner dispatches queued occurrences with the definition's pinned input
and version. The backfill never advances the live cursor. Paused definitions
stay paused while explicitly queued occurrences can still run.
