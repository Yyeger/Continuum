# Observer

Continuum Observer is an optional Phoenix LiveView UI for inspecting workflow
runs. It is not started by `Continuum.Application`; mount it in your Phoenix
router when your app directly depends on `:phoenix_live_view` and
`:phoenix_html`. Continuum declares Phoenix as optional; host applications that
mount the Observer must include the Phoenix dependencies they use.

```elixir
defmodule MyAppWeb.Router do
  use MyAppWeb, :router

  import Continuum.Observer.Router

  scope "/admin" do
    pipe_through [:browser, :authenticate_admin]

    continuum_observer "/continuum",
      instance: :myapp_continuum,
      on_mount: [{MyAppWeb.AdminAuth, :require_admin}]
  end
end
```

Do not mount the Observer publicly. Continuum does not ship authentication or
authorization logic; the host application owns access control. The optional
`on_mount:` hooks run in the LiveView session as well as on reconnects. Use
them to enforce the same admin access as the HTTP pipeline.

On a dedicated, authenticated admin host, mount `continuum_observer "/"`
in the root scope to serve runs at `/`, run details at `/runs/:id`, schedules
at `/schedules` and operational health at `/health`.

## Limit what an operator can see and do

An unrestricted mount is for instance administrators. The selector lists
`default` and namespaces in the instance's runs, one-shot schedules and
recurring definitions. For example, open `/continuum?namespace=retail` or
select `enterprise` to see the corresponding orders. Limit a mount to a
list of namespaces and disable mutations with router options.

```elixir
continuum_observer "/orders",
  namespaces: ["retail", "enterprise"],
  read_only: true,
  on_mount: [{MyAppWeb.AdminAuth, :require_order_access}]
```

A host `on_mount` hook can set these socket assigns after authenticating the
operator on both the initial request and reconnect.

```elixir
{:cont,
 Phoenix.Component.assign(socket,
   observer_namespaces: operator.allowed_namespaces,
   observer_read_only: !operator.can_manage_workflows,
   observer_operator: operator.email
 )}
```

The two namespace lists intersect. An empty list grants no access. The router
and hook can each require read-only access. Browser parameters cannot expand
these grants. The global health report covers the whole instance and is
unavailable on namespace-restricted mounts. Keep authentication in the host
pipeline and hook even for read-only access. These controls apply to the
mounted UI. Host code calling Continuum APIs must authorize those calls too.

## Find a run and inspect its history

The index groups counts across the selected namespace and search filters,
including runs beyond the current page. Choose a count to narrow the results
to that state. Select it again to clear the state filter. Changing namespaces
resets filters and pagination. A suspended run's wait hint comes from its last
journal event and can lag a concurrent wake.

Open a run to see its execution tree. Follow parent, child and continuation
links to inspect related runs. The timeline follows journal sequence, including
manual retries. Automatic activity attempts appear under their scheduling
event in recording order, up to 500 attempt records per event page. The activity
panel shows the first 100 tasks and their latest heartbeat. Hover over a
timestamp for full precision.

If the recorded workflow version is unavailable, the detail page still
shows the timeline and diagnostics. Restore that version before sending
signals or retrying activities from Observer. You can still cancel an
active run if you have write access.

Observer applies the namespace scope when loading history. Replay reads
the run and its events in one database snapshot. Passing a different
`:repo` to `Continuum.Observer.replay_report/2` returns
`{:error, :instance_repo_mismatch}`.

The runs and detail views subscribe to the per-instance `continuum:runs`
topic and reload scoped data on state changes. They do not subscribe to
per-run result payloads.

## Operate a workflow

* Send a JSON signal or cancel an active run from its detail page.
* For a discarded or dead-lettered activity on a failed run, enter an audit
  reason and select **Preview retry**. Review the timeout and retry policy.
  Check whether the original attempt produced an external effect before
  choosing **Confirm retry**. The server retains the plan and rechecks
  eligibility when executing it. The audit uses `observer_operator` or
  `"observer"` when the host supplies no identity. The same restrictions
  as `Continuum.ActivityOperations.retry/2` apply.
* Open `/continuum/schedules` for recurring definitions and the next 25
  pending starts. Each definition shows an interval or a local cron rule
  and time zone. The next occurrence is shown in UTC. If timezone data
  becomes unavailable, restore it on every node before resuming the rule.
  Pause or resume a definition in the selected namespace.
  Already queued work keeps its current state. Preview a historical UTC
  range of up to 100 slots. The UI never queues backfills. Use
  `Continuum.Schedules.backfill/4` to commit a reviewed range.
* Instance administrators can inspect `/continuum/health` for version
  and partition drift, stalled work, leases and queues. Repairs use a
  dry run and explicit confirmation through the same fenced API as
  `mix continuum.health`.

Read-only views retain inspection, backfill previews and replay. The UI
hides mutation controls and the server ignores mutation events, including
direct submissions.

## Data handling

Event payloads are decoded with `:erlang.binary_to_term/2` using `[:safe]` because Continuum
stores its own journal data as `bytea`. Treat database write access as trusted;
the Observer is not a sandbox for malicious journal rows.

Run and event payloads are bounded before decoding. Configure a unary redactor
globally with `config :continuum, observer_redactor: MyApp.Redactor`, where the
module exports `redact/1`, or pass `redactor:` and `max_payload_bytes:` to the
Observer query helpers. Oversized payloads are represented by an omission map
that includes their encoded byte size. Event pages use sequence cursors and the
display renderer also applies a hard byte cap.

## Replay diagnostics

The **Replay history** button resolves the run's stored workflow version and
compares code with recorded history. It shows outcome, loaded event count,
resolved entrypoint, snapshot use, stored-result agreement, and drift cursor
with expected/actual commands. Missing historical code is reported explicitly;
the Observer never silently substitutes the latest workflow version.

Replay runs asynchronously so the LiveView remains responsive. Each view can
run one replay at a time. It uses the read-only replay kernel: no activities,
signals, timers, or workflow mutations are performed. Reports are observations
of loaded history; a live run may progress while the report is being prepared.

The default limits are 2 seconds, 2,000 raw events, 8 MiB of combined encoded
snapshot/history data, and 64 KiB per input/result/event payload. PostgreSQL
applies byte limits before transferring payloads. An isolated worker also has
a heap cap and is terminated when its caller disappears. Oversized history,
timeouts, and unavailable code produce a diagnostic error rather than a partial
success report. Result and drift details use `observer_redactor`; redactor
failures produce a generic error without exposing the original payload.

The Phoenix-independent `Continuum.Observer.replay_report/2` helper exposes
the same report and accepts bounded overrides documented in its API. The CLI
remains available for larger offline investigations. These read limits do not
turn workflow code or a malicious database into a security sandbox.

## Host styling

The underlying `Continuum.Query` API supports nested, type-preserving attribute
filters without abandoning the generated JSONB GIN index:

```elixir
Continuum.list_runs(
  where: [{:eq, [:attributes, :customer, :profile, :tier], 4}],
  cursor: previous_page.next_cursor
)
```

Continuum includes `priv/static/observer.css` with responsive controls, a narrow-screen run list and a dark theme selected by the system color preference.
Copy or serve it from your host app if you want the default styling. One simple
option is to serve it directly from the Continuum dependency:

```elixir
plug Plug.Static,
  at: "/",
  from: :continuum,
  only: ~w(observer.css)
```

You can also copy it into your app's `priv/static` directory and allow it from
your existing `Plug.Static`:

```elixir
plug Plug.Static,
  at: "/",
  from: :my_app,
  gzip: false,
  only: ~w(assets fonts images favicon.ico robots.txt observer.css)
```
