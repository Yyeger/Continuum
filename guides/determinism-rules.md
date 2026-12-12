# Determinism Rules And Replay Drift

Continuum's core guarantee is replay: after a crash, the workflow function runs
again from the top and receives the same values for every effect that already
happened. That only works when workflow code is deterministic.

## What Workflow Code May Do

Workflow code may:

* call activities with `activity`
* wait for external input with `await signal(:name)`
* sleep with `timer/1`
* call `Continuum.now/0`, `today/0`, `uuid4/0`, `random/0`, or
  `side_effect/1`
* call `Continuum.patched?/1` for journaled patch decisions
* use `compensate/1`, `compensate_all/0`, `start_child/3`, `await_child/1`,
  `await child ...`, and `continue_as_new/1`
* call pure helper modules that are safe to replay

Each of those operations goes through `Continuum.Runtime.Effect`, which checks
the journal before doing anything live.

`Continuum.patched?/1` is the one special replay branch: when replaying a
history recorded before a patch line existed, it may return `false` without
advancing the replay cursor. That branch is keyed on command identity, so two
patch markers at different source locations do not consume each other's events.

## What Workflow Code Must Not Do

Workflow code must not directly call non-deterministic APIs such as:

* `DateTime.utc_now/0` or `Date.utc_today/0`
* `:rand.*`
* `System.*`
* `IO.*`
* `Logger.*` — use `Continuum.log/2`, which journals the breadcrumb and emits
  only at the live tail
* `Process.send/3`
* runtime lifecycle and readiness calls such as `Continuum.drain/1` and
  `Continuum.ready?/1`, or live reads such as `Continuum.get_run/2`,
  `Continuum.list_runs/1` and `Continuum.query/3`
* operator actions such as `Continuum.ActivityOperations.retry/2`,
  `Continuum.Health.repair/3` and `Continuum.Pruner.execute/2`
* `:timer.sleep/1` and the rest of the `:timer` scheduling API — use `timer/1`
* shared mutable state: `:ets`, `:dets`, `:mnesia`, `:counters`, `:atomics`,
  and `:persistent_term`
* the file system: `File.*` and `:file.*`
* the network: `:httpc`, `:gen_tcp`, `:gen_udp`, `:ssl`, and the host and
  socket parts of `:inet`
* cluster topology and remote call APIs such as `Node.list/0`, `:pg.*`,
  `:rpc.*`, and `:erpc.*`
* dynamic code loading or `apply/3`

Workflow code must also not swallow the engine's control throws. Continuum
suspends a workflow by throwing after the pending effect is journaled, so a
`catch` arm can intercept that throw and the run fails with
`Continuum.SuspendLeakError` instead of suspending. The scanner warns on both
spellings — an explicit `try do ... catch ... end` and a `catch` sitting directly
in the function body — and `rescue`/`after` are unaffected.

`Continuum.AstCheck` scans workflow modules at compile time and rejects known
unsafe calls with a remediation hint. The denylist has two layers:
`Continuum.AstCheck.forbidden_calls/0` bans individual functions and carries the
targeted hint, and `Continuum.AstCheck.forbidden_modules/0` bans modules whose
entire surface is unsafe, so `:ets.select/2` and `File.rm_rf/1` are rejected
without being enumerated. The per-function hint wins when both match.

## Helper Modules

Workflow code often calls into helper modules for pure transformations. The
scanner cannot follow into arbitrary helpers, so v0.2 emits a compile-time
warning for every external module a workflow calls that is not known to be
deterministic. A helper module is *trusted* when one of the following holds:

* it is in the stdlib allowlist (`Enum`, `Map`, `String`, `Integer`,
  `Decimal`-shaped collections — see `Continuum.AstCheck.trusted_stdlib/0`)
* it exports `__continuum_pure__/0` because it does `use Continuum.Pure`
* it is listed in `config :continuum, trusted_modules: [MyApp.PriceMath, ...]`

```elixir
# A helper module that should be safe to call from a workflow.
defmodule MyApp.PriceMath do
  use Continuum.Pure

  def total(items), do: Enum.reduce(items, 0, &(&1.price + &2))
end
```

`use Continuum.Pure` runs the same AST scan over every function in the helper
module at its compile time. Non-deterministic calls become a compile error in
the *helper*, not in the workflow.

Unmarked helpers produce a warning by default. To turn the warning into a
compile error:

```elixir
config :continuum, untrusted_call_severity: :error
```

Use `:trusted_modules` for third-party or externally audited modules that you
cannot annotate with `use Continuum.Pure`:

```elixir
config :continuum, trusted_modules: [Decimal, Money]
```

The scanner cannot transitively follow into helper code — that would require a
full compile-time call graph. The trust marker is the boundary; audit the
inside of a trusted helper module the same way you audit workflow code.

## Replay Drift

Replay drift means the workflow asks for a different effect than the next event
in the committed history. For example, an old history may contain an activity
at cursor 0, while the new code calls a timer at cursor 0. Continuum raises
`Continuum.ReplayDriftError` instead of guessing.

Do not reorder, remove, or change the meaning of effects in a workflow version
that still has active runs. Prefer one of these patterns:

* add new effects after existing effects
* put externally visible work in activities
* bump the workflow version for incompatible state changes
* use `Continuum.patched?/1` for compatible in-place branches that must keep old
  in-flight histories on the old path
* use `Continuum.Test.assert_replays/3` with committed golden histories before
  shipping workflow edits

## Generated Version Entrypoints

`use Continuum.Workflow` generates a hidden `V_<hash>` module for the compiled
workflow body. Durable Postgres runs execute and resume through that generated
entrypoint, so old loaded code can continue to service in-flight histories after
the public workflow module is recompiled.

The generated body has the same determinism scan as the public module. Same
module references such as `__MODULE__.helper(input)` are rewritten to the
generated entrypoint so helper calls stay pinned to the old body during replay.

## Side Effects

`Continuum.side_effect/1` is the escape hatch for deterministic values that are
not worth a full activity, such as choosing a UUID-like correlation key or
capturing a small derived value. The function runs only at the live tail; its
return value is journaled and later replayed.

Every value crossing a journal boundary must remain meaningful after replay on
another process or node. Workflow and child inputs, side-effect and activity
results, and signal payloads may use ordinary nested ETF data, but must not
contain PIDs, references, ports, or functions. Continuum checks recursively
before committing and raises `Continuum.DurableTermError` with the invalid
value's path.

Do not use `side_effect/1` for external work. HTTP calls, database writes,
payments, emails, and anything that needs retry/idempotency belong in
activities. `side_effect/1` composes with v0.3 effects (`patched?/1`,
compensations, child waits, snapshots, and `continue_as_new`) because it still
uses the same command identity and replay cursor as every other effect.

## Continuing As New

`continue_as_new/1` journals `run_continued_as_new` and then terminates the
current engine with a dedicated sentinel. Code after it in the same branch is
not executed. Treat it as a tail call.

Use `mix continuum.archive_continued_chains` to remove expired non-tail cycles
once your retention policy allows it. The task never deletes the live tail.

## Parallel Compensation

`compensate_all()` remains sequential LIFO. `compensate_all(mode: :parallel)`
schedules every pending compensation before suspending and then resumes when
each scheduled compensation has a terminal journal event. Parallel mode trades
strict rollback ordering for lower latency; use it only when compensations are
independent.

Parallel compensation is still deterministic because the scheduled
compensations and their terminal events are journaled. Replays consume the
journaled batch instead of scheduling new work.

## Golden-History Test

Record a known-good history once:

```elixir
{:ok, run_id} = Continuum.Test.start_synchronous(MyApp.OrderFlow, input)
{:ok, _} = Continuum.await(run_id, 5_000)
Continuum.Test.dump_history!(run_id, "test/golden/order_v1.journal")
```

Assert future code still replays it:

```elixir
history = Continuum.Test.load_history!("test/golden/order_v1.journal")
Continuum.Test.assert_replays(MyApp.OrderFlow, input, history)
```

If this test fails, treat it as a compatibility break for in-flight workflows.
