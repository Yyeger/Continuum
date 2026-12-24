# CLAUDE.md

Orientation for agents working on Continuum. Current package version: **0.12.0**.
The [changelog](CHANGELOG.md) records release verification and upgrade steps.

[ROADMAP.md](ROADMAP.md) is the current scope record. Setup and verification
commands are below, and the [guides](guides/) document supported behavior.
Earlier release narratives live in the changelog; historical architecture is in
[dev/architecture-history.md](dev/architecture-history.md).

## Git authorization

Read-only git inspection is always fine. Do not commit, push, reset, discard,
stash, rebase, merge, or delete branches without explicit user authorization.
Honor the scope of that authorization: “commit after each step” authorizes
those commits for the task, but does not authorize a push or destructive cleanup.
A plan file, changelog entry, or general “looks good” is not authorization.

## Working rules

- Keep workflow effects behind `Continuum.Runtime.Effect`; adapters share replay
  semantics. Live execution and offline replay both use `Context.validate_return!/1`.
- PostgreSQL and SQLite share one durable journal implementation
  (`Journal.Postgres`, fronted by `Journal.SQLite`). Select durable behavior with
  `Journal.is_durable_journal/1`, never by matching `Journal.Postgres`. Keep
  dialect differences in `Continuum.Runtime.SQL` or explicit `SQL.dialect/1`
  branches; adding SQLite support must not change PostgreSQL behavior, so
  prefer a SQLite branch over rewriting a PostgreSQL statement.
  SQLite read-validate-write transactions must use `SQL.transaction/3`
  (`BEGIN IMMEDIATE`); local wakeups go through `SQL.after_commit/1`.
- Invalid workflow results become durable terminal failures; journal outages
  remain recoverable. Keep terminal journal writes outside the workflow catch-all.
- Activity execution belongs to its worker. Killing the worker must terminate
  its body, including bodies that trap exits.
- Use the instance's repo and journal and preserve captured fencing tokens.
  Bind durable waits, lease adoption and signal validation to `start_id`.
  A pruned run's UUID can be reused within the same namespace.
- Use `SQL.history_transaction/2` for manual retries, pruning and chain
  archival. PostgreSQL requires `READ COMMITTED` for these operations.
  Lock parents before children, recheck ownership after locking and include
  inherited `ChildRef` values when validating retry history.
- Pure helper versions are pinned transitively in generated workflow code.
  Preserve historical helper BEAMs and follow the migration guidance in
  [workflow versioning](guides/workflow-versioning.md).
- Before changing effects or event shapes, check live and offline replay,
  snapshots, cancellation, manual retry, and in-memory parity. Do not infer
  support for manual batch retry from automatic retry.
- New runtime processes need a written reason. Avoid new configuration or public
  API changes without a concrete need and explicit task scope.
- Public functions and macros need documentation. Keep history compatibility
  deliberate; do not regenerate golden histories merely to hide a mismatch.
- Run relevant tests after changes. For substantial runtime changes, use seeds
  0, 1, 42, 100, 1000, and 99999 and run cluster tests separately.

## Current scope

C1–C5 and K1–K2 are completed correctness fixes. F1–F4 are also implemented
and committed separately: atomic Multi ingress, bounded dynamic fan-out,
recurring schedules, and Observer replay diagnostics. Their verification and
compatibility requirements are recorded in ROADMAP.md. Additional feature
candidates remain outside this scope. Keep `REVIEW_v0.8.1.md` local and ignored,
and do not recreate `CONTRIBUTING.md`.

- Transactional signals share the application repo. Use the outer
  `Continuum.Multi.transaction/3` for prompt local wakes. Plain Ecto transactions
  rely on notifications and catch-up. For `await_any`, the engine and timer wheel
  must agree on eligibility and leave other messages queued. Keep full replay
  and snapshot outcomes identical.
- Multi ingress and one-shot scheduling use the instance's durable repo.
  Keep schedule insertion and workflow-version registration on the caller's
  transaction connection. Dispatch starts after commit. Preserve idempotency
  reservations on duplicate workflow starts.
- SQLite is a single-node backend (S1–S4 in ROADMAP.md). Clustering and event
  partitions stay PostgreSQL-only. Preserve stored SQLite IDs during recovery
  and schedule dispatch, including legacy 16-byte UUIDs.
- `activity_map/3` uses complete scheduling windows. Preserve its manifest,
  input ordering, bounded pending work, and event/snapshot parity.
- Recurring definitions pin workflow versions, even while paused. Preserve
  occurrence uniqueness. Regular generation advances the cursor atomically.
  Backfills leave it in place, default to preview, and check the namespace
  and overlap policy before queuing missing slots. Keep UTC intervals stable
  across calendar changes. Recheck schedule ownership when committing a
  start or updating an attempt.
- Named queries replay the pinned version and stop at unrecorded effects.
  Keep answers transient and verify parity with snapshots disabled.
  Add new operator actions to `Continuum.AstCheck` and call
  `Context.reject_read_only!/1` at each entry point to protect replay of
  previously compiled workflows.
- Observer replay must remain read-only, bounded, and redacted. Host apps own
  authorization through their HTTP pipeline and LiveView `on_mount` hooks.

## Setup and verification

Fresh installations include the full schema. A fully migrated v0.11.0 database
needs no schema changes for v0.12.0. For the [v0.11.0 upgrade](guides/schedules.md#upgrade-an-existing-installation)
from v0.9.x or v0.10.0 on either database, stop workers and writers. Generate
and apply the calendar migration using the installed version, then generate
and apply the identity migration with `--from 0.11.0`. Run
`mix continuum.doctor` before restarting. Upgrade all runners before enabling cron.

Local PostgreSQL uses **localhost:5433**, as configured by `docker-compose.yml`
and `config/test.exs`. Start it with `docker compose up -d` or
`podman-compose up -d` (start your Podman machine first if required).

```sh
mix deps.get
mix compile --warnings-as-errors
mix format --check-formatted
mix credo --strict
mix test
mix test.cluster
CONTINUUM_PARANOID=1 mix test --seed 0
mix docs.check
mix run examples/sqlite_quickstart.exs
```

`mix test` creates and migrates the test database. SQLite tests run in the same
suite against `tmp/continuum_test.sqlite3`, rebuilt from the generated migration
at startup; they need no service. Run cluster tests separately from the regular
suite because real peer nodes share PostgreSQL. Record which
checks actually ran and their results; do not regenerate golden histories to
hide a failure.
