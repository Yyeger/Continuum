# Namespaces

Namespaces are soft tenancy inside one Continuum instance and one repo. They are
row metadata on `continuum_runs`, not a separate process tree.

```elixir
{:ok, run_id} =
  Continuum.start(MyApp.OrderFlow, input,
    namespace: "tenant-a",
    attributes: %{region: "eu"}
  )
```

`Continuum.list_runs/1` and `Continuum.Observer.list_runs/1` default to the
`"default"` namespace. Pass `namespace: "tenant-a"` to list or search another
namespace.

Run-id keyed operations remain global when `:namespace` is omitted because run
ids are UUIDs. Service layers can add an expected-value guard to every access:

```elixir
Continuum.get_run(run_id, namespace: "tenant-a")
Continuum.await(run_id, 5_000, namespace: "tenant-a")
Continuum.signal(run_id, :approved, %{}, namespace: "tenant-a")
Continuum.signal_unique(run_id, :approved, %{}, "delivery-42", namespace: "tenant-a")
Continuum.cancel(run_id, namespace: "tenant-a")
Continuum.set_attributes(run_id, %{region: "eu"}, namespace: "tenant-a")
```

Every guarded operation returns `{:error, :not_found}` when the run does not
exist or its namespace differs, without revealing which case occurred and
without mutating the run. Signal, cancel, and await retain their existing
behavior of following `continue_as_new` to the live tip.

PostgreSQL and SQLite check the namespace again when they lock a run for
signal delivery or cancellation. The same guard covers lease acquisition
and pending cancellation requests to unreachable owners. If pruning frees
an ID and another namespace reuses it, an earlier request cannot affect
the replacement. A guarded await uses completion notifications to wake up
and reads its result from the journal with the namespace filter applied.

During a rolling upgrade, a node forwards a guarded cancellation directly
only to engines that support the namespace check. If an older engine owns
the lease, the caller receives `{:error, :owned_elsewhere}` and the owner
picks up the pending request on its next heartbeat. If that owner dies,
the dispatcher prioritizes the request once the lease expires, even when
the workflow is waiting on a future timer. It uses the new lease to cancel
the run without loading the old workflow module or decoding its input.

The host application still owns authentication and authorization; the guard
prevents an already-authorized service path from accidentally crossing tenant
boundaries. For hard isolation, use separate Continuum instances and repos;
namespaces are a softer filter inside one instance.
