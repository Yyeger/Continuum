# Continuum roadmap

The current package version is **0.11.1**. See [mix.exs](mix.exs) and
the [changelog](CHANGELOG.md) for release notes and verification.

## v0.11.1 — Dependency security and compatibility

- Require Postgrex 0.23.1 or a later 0.23 patch. Raise the minimum versions
  of LiveView and Plug when installed. Audit the library, the orders example
  and clean resolutions of both the minimum and latest supported dependencies.
- Test OTP 28 alongside OTP 27 and 29. Cover a slow activity, a competing
  worker and replay after restart on PostgreSQL
  ([issue #5](https://github.com/Yyeger/Continuum/issues/5)). Postgrex
  0.22.4 is excluded because of a [security advisory](https://osv.dev/vulnerability/EEF-CVE-2026-139965).
- Keep the v0.11.0 schema, journal format and workflow API unchanged.

## Examples, benchmarks and adoption

1. Build a runnable human approval example inspired by the
   [AshAgent evaluation](https://github.com/lukegalea/ash_agent/issues/65).
   Count calls to a simulated model, restart while waiting for approval and
   deliver the same decision twice. Show how a committed result is reused
   and how the host handles an external effect with an unknown outcome.
   Try the same workflow in an Ash application with Ash actions in activities.
2. Compare a GenServer, Oban, Oban Pro, Temporal and Continuum on the same
   business process. Include when a simple background job is enough.
3. Publish a production checklist covering migrations, version retention,
   event partitions, pruning, monitoring and recovery.
4. Publish reproducible [benchmarks](bench/) for 100,000 suspended workflows,
   concurrent activities, long histories and recovery after node failure.
   Include hardware, database settings, latency and throughput with results.
5. Extend the [orders example](examples/continuum_example_orders/README.md)
   with a payment webhook, duplicate delivery and recovery after a crash.
   Explore an isolated interactive demo and a Jido example after collecting
   feedback from users trying the first integration.

## Proposed releases

Prioritize reliable incoming events and safe deployments. Use feedback from
the integration examples to refine the scope. Release numbers and API names
below are proposals. See the [implemented milestones](#release-milestones)
for features available through v0.11.0.

### v0.12.0 — Webhooks and workflow signals

A payment webhook arrives while an order is waiting for payment. The app
needs to save the payment and notify the workflow, even if it crashes just
after the database commits or the provider sends the event twice.

1. **Transactional signals.** Add `Continuum.Multi.signal` alongside
   [enqueue and scheduling](lib/continuum/multi.ex). Write the signal and
   the application changes in one `Ecto.Multi` on the same repo. Wake the
   workflow only after commit. A rollback must also release the delivery ID
   so the provider can retry.
2. **Wait for multiple signals.** Let `await_any` wait for payment, a
   cancellation request or a payment failure with one shared deadline.
   Record the winning signal or timeout once, leave other signals queued
   and reproduce the same outcome during replay, with or without a snapshot.

Verify rollback, a crash immediately after commit, concurrent deliveries
and retries across `continue_as_new` on PostgreSQL and SQLite. Preserve
[signal validation](guides/signal-contracts.md), namespace checks and
[delivery guarantees](guides/idempotent-ingress.md#unique-signals).

### v0.13.0 — Keeping workflows running across deployments

- Automate preservation of [historical workflow and helper BEAMs](guides/workflow-versioning.md#pure-helper-versions).
  Generate a manifest so a clean release can include the required versions
  and their transitive `Continuum.Pure` dependencies.
- Extend `mix continuum.versions.check --strict` to detect missing helpers
  and flag queued activities whose module, function or arity is unavailable.
  Document how to handle changes to activity inputs that an export check
  cannot detect.
- Add bounded, read-only [replay](guides/replay.md) across a selection of
  histories. Report drift and missing versions separately so teams can
  investigate individual runs before deploying.

In CI, build two application releases from clean directories. Suspend a
workflow on the first, change a helper in the second, then upgrade and
resume the original run. Verify that it uses the old helper, new runs use
the new helper and previously committed activities do not execute again.

### v0.14.0 — Updating and retiring recurring schedules

Today, even a [paused schedule](guides/schedules.md#recurring-utc-intervals)
keeps its workflow version pinned. A billing team should be able to move
next month's invoices to a new workflow while this month's runs finish.

- Preview and apply changes to the interval, cron rule, time zone or pinned
  workflow version from a chosen point in time. Preserve queued occurrences,
  run IDs and history. Show which rule and version a backfill would use
  when its date range crosses the change.
- Retire a definition permanently. Stop generating occurrences and let
  pending work finish. Version cleanup should release the old code once
  no runs, schedules or other definitions require it.
- On both databases, change a schedule while the runner is generating
  occurrences. Verify that retries create at most one run per scheduled slot.

### v1.0.0-rc.1 — Compatibility testing

Review the [public result types](guides/public-types.md) and document which
APIs, error values, journal formats and snapshots will remain compatible.
Exercise upgrades from supported earlier releases on PostgreSQL and SQLite
with live runs and recurring schedules. Publish benchmark results and
migration instructions. Review the production checklist with users and
resolve replay or migration regressions before the stable release.

### v1.0.0 — Public API stability

Freeze the reviewed public API and publish the compatibility and deprecation
policy with the stable release. Track this work in
[issue #3](https://github.com/Yyeger/Continuum/issues/3).

## Later candidates

**Signal with start.** Let the first event for an order create the workflow
and deliver the signal atomically. Before adding an API, define how a business
key selects a run after completion or pruning and how a separate delivery ID
deduplicates messages across a continuation chain.

Revisit cluster-wide activity limits after 1.0 if users need them. Distinguish
the number of simultaneous calls across nodes from a provider's requests
per second. Existing [queue limits](guides/activities-retries-idempotency.md)
apply per runtime instance.

Other open ideas include workflow updates that return a business result,
payload encryption, a virtual test clock, manual retries of failed batch
members and workflow execution deadlines.

## v0.9.4 (implemented) — Reliability and developer experience

The following release checklist records the original findings and acceptance
criteria. The fixes preserve v0.9.0 schemas and journal and snapshot formats.

The December 12, 2026 review reproduced all nine findings in steps 1–4 on
**PostgreSQL 18 and SQLite** at [`d543046`](https://github.com/Yyeger/Continuum/commit/d543046c663e711787e0b4143e741699354b36a2).
All six [CI jobs](https://github.com/Yyeger/Continuum/actions/runs/48968266147)
passed at that commit. The findings below came from separate, temporary
checks. Each fix should add a regression test that fails on the reviewed code.

### 1. Protect live workflows during cleanup

- **High — [Pruning can strand a parent](lib/continuum/pruner.ex).** A child
  finishes while its parent waits for a signal. If the child's retention
  expires, pruning deletes the result. After the signal arrives,
  `await_child/1` treats the missing child as pending and the parent stays
  suspended. Check for live parents during planning and again before deletion.
  Verify that the parent receives the same result with and without pruning,
  and that expired chains become eligible once the parent is terminal.
- **High — [Archival forgets signal delivery IDs](lib/mix/tasks/continuum.archive_continued_chains.ex).**
  After a workflow consumes a signal and calls `continue_as_new/1`, retrying
  the same delivery returns `:duplicate`. Archiving the predecessor changes
  that response to `:delivered` and adds a second mailbox entry. Preserve
  deduplication for the live chain across archival. Test retries through both
  the original run ID and the successor.

### 2. Make scheduled starts reliable

- **High — [An unrelated run can satisfy a schedule](lib/continuum/runtime/schedule_runner.ex).**
  Reusing an existing `:run_id` marks the schedule as started without running
  its work. Verify that an existing run belongs to the same occurrence before
  treating it as a successful retry. Report a collision explicitly and retain
  crash recovery for a genuine retry.
- **High — [One unreadable input blocks a batch](lib/continuum/runtime/schedule_runner.ex).**
  The runner decodes the entire batch after claiming it. One decoding failure
  left both the bad row and a healthy row in `starting` with no recorded error.
  Handle failures per occurrence, apply the bounded retry policy and verify
  that healthy work starts in the same poll.
- **Medium — [Whole-second UTC timestamps fail](guides/schedules.md#recurring-utc-intervals).**
  The guide's `~U[2026-10-01 12:00:00Z]` raises an Ecto precision error in
  both [`schedule_at/4`](lib/continuum/schedules.ex) and
  [`schedule_every/4`](lib/continuum/recurring_schedules.ex). Normalize UTC
  timestamps to microsecond precision without changing the instant. Cover
  whole seconds, milliseconds and microseconds, including `Multi.schedule_at/6`.

### 3. Enforce unique delivery and preserve workflow results

- **Medium — [Unique operations accept nil keys](lib/continuum.ex).** Two
  `start_unique/3` calls with `idempotency_key: nil` started separate runs.
  Two `signal_unique/5` calls with a nil delivery ID both delivered. Reject
  missing or invalid keys before writing anything. Keep unkeyed `start/3`
  and `signal/4` available.
- **Medium — [Ordinary results can redirect await](lib/continuum/runtime/engine.ex).**
  A workflow returning `{:continued, id}` caused `await/3` to return another
  run's result. Check recorded continuation links before following a successor.
  Test ordinary tuples, genuine continuations and child waits.

### 4. Fix Observer inspection and notifications

- **Medium — [Redaction can crash activity inspection](lib/continuum/observer.ex).**
  A redactor returning `:redacted` causes `list_activity_tasks/2` to raise
  `BadMapError`. Handle non-map redactions safely and verify that the run
  detail page renders without exposing the original arguments.
- **Low — [Completion notifications are duplicated](lib/continuum/runtime/engine.ex).**
  One completed run produced two `:run_finished` messages and two
  `:run_state_changed` messages. Give each transition one broadcaster and
  verify one notification per topic for a normal completion.

### 5. Restore the example application and test a clean install

The [orders example](examples/continuum_example_orders/README.md) has two
independent problems reproduced on a fresh PostgreSQL database.

- All ten [example migrations](examples/continuum_example_orders/priv/repo/migrations)
  succeeded, but the schema lacked the schedule, recurring schedule and ingress
  key tables. It also lacked run idempotency, activity queue, signal correlation
  and timer ownership columns. Bring the example up to the current schema.
- With the current generated schema, the approved order, rejected order and
  subscription workflows completed. The [smoke script](examples/continuum_example_orders/scripts/smoke_test.exs)
  then raised `KeyError` on `page.total`. Use `entries` and `next_cursor` exposed
  by [`Continuum.Page`](lib/continuum/page.ex) and scope assertions to each
  smoke run so the script can run twice against the same database.

Add a dedicated [CI job](.github/workflows/ci.yml) that starts with an empty
database, applies the example's own migrations and runs the smoke script.
Keep the existing dependency audit and in-memory tests.

### 6. Verify the release candidate

- Include the dependency fixes already on `main` in `d543046`. Run
  `mix hex.audit` for both committed lockfiles and the minimum and latest
  unlocked dependency sets.
- Run the regular suite with seeds `0`, `1`, `42`, `100`, `1000` and `99999`.
  Run `mix test.cluster` separately to avoid sharing database state with
  another suite. Check offline replay, existing golden histories and the
  `CONTINUUM_PARANOID=1` replay sweep.
- Check formatting, compilation with warnings as errors, strict Credo,
  generated documentation links, the downstream consumer and `mix hex.build`.
  Record the results and any upgrade instructions in the release notes.

## Release milestones

### v0.9.5 (implemented) — Observer and developer experience

Make it easy to answer three questions from the [Observer](guides/observer.md).
Which runs need attention? What is each run waiting for? What can an operator
safely do next?

| Feature | Expected behavior | Estimated effort |
|---|---|---|
| Namespace selector | Show authorized namespaces, including the example's `retail` and `enterprise` runs, which the default index omits. | Small |
| Summary dashboard | Show running, suspended, failed and completed counts for the selected scope. | Medium |
| Execution timeline | Show activities, signals, timers and retries in journal order. | Medium |
| Execution tree | Navigate parents, children and continuations without copying run IDs. | Medium |
| Schedule management | Inspect upcoming work, pause or resume definitions and preview backfills. | Medium |
| Activity retries | Show the existing retry plan and require confirmation before execution. | Medium |
| Read-only mode | Let hosts disable mutations in the UI and on the server while retaining inspection and replay. | Medium |
| Responsive layout and dark mode | Keep run details, timelines and controls usable on narrow screens and in both themes. | Small–medium |

The host application controls authorization. The [README](README.md) shows
the updated Observer and compares read-only and operator capabilities.

### v0.9.6 (implemented) — Operational reliability and onboarding

- An opt-in activity heartbeat timeout retries stalled work before its
  overall deadline. Automatic lease renewal does not count as progress.
  Timed-out attempts cannot commit late results.
- `mix continuum.install` guides setup. `mix continuum.doctor` checks the
  schema, runtime configuration and missing workflow versions.
- The [SQLite quickstart](guides/sqlite.md) runs without an external database.
  The [orders demo](examples/continuum_example_orders/README.md) covers
  payments, retries, compensation, scheduling and crash recovery.

### v0.10.0 (implemented) — Named read-only workflow queries

Callers can ask whether an order is waiting for fraud review with
`Continuum.query(run_id, :order_status)`. [Named queries](guides/search-and-query.md#named-workflow-queries)
use the pinned workflow version and bound replay work. They give the same
answer with or without a snapshot and cannot schedule effects or mutate
history. See [issue #2](https://github.com/Yyeger/Continuum/issues/2).

### v0.11.0 (implemented) — Cron schedules and workflow recovery

[Calendar schedules](guides/schedules.md#calendar-schedules) support rules
such as invoicing at 09:00 on the first day of each month in `Europe/Rome`.
Nonexistent local minutes are skipped and repeated minutes run once at the
earlier instant. UTC occurrence IDs, committed cursors and interval cadence
survive timezone data updates. Existing downtime and overlap policies apply.
See [issue #1](https://github.com/Yyeger/Continuum/issues/1).

- Schedule runners recheck ownership before starting work. Recovery preserves
  existing SQLite IDs, including raw UUIDs. Durable waits, lease adoption and
  signal validation track the original run even when its UUID is reused.
- A parent can pass a completed child's reference to its successor. Manual
  retry checks inherited references before repeating an activity. Pruning and
  archival recheck parent links after acquiring locks.
- Named queries and Observer replay reject operator mutations. Doctor checks
  the default activity executor's dependencies.

The [database upgrade](guides/schedules.md#upgrade-an-existing-installation)
from v0.9.x or v0.10.0 requires two migrations on PostgreSQL and SQLite.
Apply the calendar migration first, then the run and activity result identity
migration (`--from 0.11.0`). The second migration also transfers completed
children to verified successor runs. Fresh installations include both changes.

All 1,031 checks passed on each of the six seeds in [CLAUDE.md](CLAUDE.md).
The paranoid replay sweep and all 15 cluster tests passed separately.

## v0.9.3 scheduling features

- Commit a one-shot schedule alongside the business write that creates it using
  `Continuum.Multi.schedule_at/6`. A failed transaction leaves neither row.
- Recover elapsed slots from an interval definition using `Continuum.Schedules.backfill/4`.
  Operators can preview up to 100 slots, then queue missing occurrences with
  the definition's pinned input, workflow version, and overlap policy.

Both features use the existing PostgreSQL and SQLite schemas and the ordinary
schedule runner. See the [scheduling guide](guides/schedules.md).

## v0.9.2 patch scope

Service layers can supply an expected namespace when inspecting or managing
schedules. Single-row reads and mutations check it in the database, and
list queries apply it before pagination. Both durable backends use the
existing namespace columns. See the [schedule guide](guides/schedules.md).

## v0.9.1 patch scope

Operators can find direct children, continuation chains, and immediate successors
through the existing paginated run search on PostgreSQL and SQLite. These filters
use existing columns and namespace rules. The patch also updates both dependency
locks, audits the example app in CI, and preserves lease tracking across a failed
database checkout. No migration or workflow history conversion is required.

## Completed correctness milestone

The user-visible problem is that invalid workflow outcomes, orphan activity
bodies, replay inconsistencies, stale helper code, and slow lease renewal can
undermine durable execution. The accepted scope is **C1–C5 and K1–K2**, listed
below. Each fix has its own commit.

| ID | Required behavior | State |
|---|---|---|
| C1 | Invalid results and errors persist as durable terminal failures; database outages remain recoverable | Implemented; targeted tests passed |
| C2 | Activity bodies stop when their worker dies | Implemented; targeted tests passed |
| C3 | Rejected snapshots cannot leave replay using an incomplete history | Implemented; targeted tests passed |
| C4 | Offline replay detects swallowed suspension and invalid returns | Implemented; targeted tests passed |
| C5 | Unsupported manual retries of batch activities fail before any mutation | Implemented; targeted tests passed |
| K1 | Static Pure helpers participate in identity and retain historical implementations | Implemented; targeted tests passed |
| K2 | Lease renewal batches preserve fencing, cancellation, and transient-failure handling | Implemented; targeted tests passed |

Acceptance requires focused regression coverage, the regular suite across the
six seeds listed in CLAUDE.md, separate cluster tests, clean compilation, formatting,
and strict lint. Documentation must distinguish committed external results
from possibly repeated activity attempts, and describe helper upgrade behavior.
Verification passed: 658 checks per seed, all 9 cluster tests, compilation,
formatting, strict lint, and generated documentation links.

Compatibility: K1 changes hashes of workflows with Pure dependencies. Preserve
the complete old release for legacy runs or drain them before upgrading; see
[workflow versioning](guides/workflow-versioning.md). C5 adds an explicit error
for an operation whose replay was unsupported. These fixes are included in
v0.8.5 together with the feature milestone below.

## Completed feature milestone

F1–F4 were authorized, implemented, tested, and committed as separate steps.
All changes below are included in **v0.8.5**.

| ID | Implemented behavior | Commit |
|---|---|---|
| F1 | `Continuum.Multi.enqueue/5` atomically inserts work and ingress keys with business writes; dispatch follows commit and survives producer exit | `dc66c0f` |
| F2 | `activity_map/3` records input fingerprints, schedules bounded windows, preserves result order, and supports crash recovery and snapshots | `6ebe1a2` |
| F3 | UTC recurring definitions with distinct occurrences, explicit overlap/missed policies, bounded catch-up, and list/pause/resume/inspection APIs | `090c959` |
| F4 | Asynchronous read-only Observer replay reports with drift details, version resolution, snapshot use, result agreement, redaction, host authorization hooks, and work limits | `a808bc7` |

An integration follow-up (`a789e3c`) fixes PostgreSQL encoding of `nil` workflow
inputs, including Multi ingress and recurring occurrence starts.

Acceptance verification:

- The regular suite passed **688 checks (11 properties and 677 tests)** on each
  seed **0, 1, 42, 100, 1000, 99999**. All **9** cluster tests passed separately.
- Compilation with warnings as errors, formatting, strict Credo, and generated
  documentation links passed. ExDoc still reports the two existing hidden
  references in configuration and activity-context documentation.
- Generated fresh migrations passed up/down; the generated `--from 0.8.1`
  upgrade passed up/down/up over the historical schema in an isolated database.
- Four independent database connections generated one occurrence and advanced
  its definition cursor once. Multi ingress was also checked across independent
  connections for pre-commit invisibility and recovery after producer exit.

Compatibility and scope:

- Existing installations must run
  `mix continuum.gen.migration --from 0.8.1 --repo MyApp.Repo` and
  `mix ecto.migrate` before starting the updated runtime. Fresh installs use the
  current generator. Version preflight and GC account for pending occurrences
  and paused recurring definitions.
- Dynamic maps wait for a complete window before scheduling the next. Manual
  batch retries and batch compensation remain unsupported.
- Recurrence is based on UTC intervals; calendar/cron and timezone rules remain
  excluded. Missed `:skip` coalesces overdue times into the latest due slot;
  overlap `:skip` records an occurrence without starting another run.
- Observer replay is a bounded report, not an interactive debugger. Host apps
  must supply their existing authorization hooks. Larger offline investigations
  can use the replay CLI.
- Payload encryption, workflow queries, heartbeat timeout enforcement, and
  other deferred candidates remain excluded from v0.8.5.

A future milestone should be selected using adopter feedback and name its user
problem, compatibility cost, observable acceptance checks, and exclusions.
Keep at most one substantial replay-semantics change in a feature milestone.
Adopter evaluation can start before API freeze; it does not require waiting for
all candidate features or committing to the older roadmap's dates.

## SQLite backend milestone

The user problem (issue: "Add support for Sqlite (via Honker?)") is that
Continuum required a PostgreSQL server even for applications that run on one
node. The accepted scope is a single-node SQLite backend through the optional
`ecto_sqlite3` dependency, delivered in separate commits and released in
**v0.9.0**. It changes no event
shapes or replay semantics.

| ID | Implemented behavior | Commit |
|---|---|---|
| S1 | `Continuum.Runtime.SQL` dialect seam and the SQLite schema from `mix continuum.gen.migration` | `097c2b8` |
| S2 | `Journal.SQLite` over the shared journal implementation; durable behavior selected by `Journal.is_durable_journal/1` | `b839420` |
| S3 | Leases, run and activity dispatch, timer wheel, signal router, recovery, and schedules on SQLite | `a52573e` |
| S4 | Queries, `set_attributes`, Multi ingress, operator actions, pruning, health, Observer replay, and `Continuum.Test` on SQLite | `6b966b7` |

A related general fix (`a5e281a`) stops the timer wheel from ticking before a
timer's due microsecond, which could park a due timer until the next refresh.

Decision: Honker was evaluated and not adopted. It talks to SQLite through
its own `exqlite` connection and a separately built Rust extension, while
Continuum's durable state already lives in fenced tables behind the host's
Ecto repo. On one node, SQLite's only missing primitive (`LISTEN`/`NOTIFY`) is
covered by after-commit local wakeups, with the existing polls as backstops.
Honker remains a candidate for cross-process wakeups if multi-process SQLite
deployments are ever in scope.

Acceptance verification:

- The regular suite passed **748 checks (11 properties and 737 tests, 59 of
  them SQLite)** on each seed **0, 1, 42, 100, 1000, 99999**. All **9** cluster
  tests passed separately. Compilation with warnings as errors, formatting,
  strict Credo, and generated documentation links passed, with the two existing
  hidden-reference ExDoc warnings.
- SQLite tests run a full runtime end to end (retries, parallel activities,
  timers, signals, children, cancellation, `continue_as_new`, schedules, and
  reclaiming a run after its engine is killed) and cover fencing and
  exactly-one claims under concurrency. The generated SQLite migration is
  applied at every test start and migrated up and down in isolation.
- During development some full-suite runs had one PostgreSQL test fail on a
  short `await`. The recurring case, `ActivityOperationsTest`, was traced to
  manual retries stamping `available_at` with the application clock while the
  claim reads the database clock; the local container's clock drifted up to
  2.5 ms behind the host. Manual retries now use the database clock (fixed
  before v0.9.0), and the six seeds above were rerun after the fix.

Compatibility and exclusions:

- The v0.9.0 release required no PostgreSQL migration. At that time SQLite
  supported fresh installs only. The [v0.11.0 upgrade](guides/schedules.md#upgrade-an-existing-installation)
  supports existing SQLite databases on v0.9.x and v0.10.0.
- Clustering and event partitions (`:partitions_unsupported_on_sqlite`) remain
  PostgreSQL-only. SQLite supports a single node and has no cross-process
  wakeups.
- SQLite attribute filters reject list values; numbers compare by JSON text.
- The Oban executor is not covered by the SQLite tests. Postgrex remains a
  dependency.

## Sources and history

- [Agent guidance](CLAUDE.md): setup, verification, and runtime invariants.
- [Supported guides](guides/): current APIs and operational behavior.
- [Changelog](CHANGELOG.md) records release history, upgrades and verification.
- [Original architecture and roadmap](dev/architecture-history.md): historical
  rationale and obsolete API/schema sketches, clearly separated from current
  guarantees. Its old unknown-version terminal state is not current behavior.

The earlier local audit register is historical input, not a competing current
plan. Its previously fixed entries must not be copied forward as open defects
without fresh verification. The completed v0.8 scope cap is likewise history.
