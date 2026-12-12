# Retention and terminal-run pruning

Workflow retention sets `retention_until` when a run becomes terminal. Use the
terminal-run pruner to remove expired histories in bounded batches:

```console
# Dry run
mix continuum.runs.prune --repo MyApp.Repo --batch-size 100

# Execute one batch
mix continuum.runs.prune --repo MyApp.Repo --batch-size 100 --execute
```

The pruner treats a `continue_as_new` chain as one unit. Every incarnation must
be terminal and expired. A live parent may still await a completed child, so
the pruner checks the parent during planning and again before deletion.
The same protection applies to failed root workflows whose last activity
can be retried manually. A retry can resume just before `await_child/1`.
The child stays available through the failed parent's retention deadline,
including indefinitely when the parent has no deadline. Once the parent
expires or finishes without an available retry, prune the expired child chain
first. The parent becomes eligible in a later batch once no child references
remain.

Retry preview and execution check child starts in the parent's snapshot
and subsequent journal events, plus any `ChildRef` passed in the input to
`continue_as_new`. These checks still apply after the predecessor has been
archived. If an unawaited child's entire chain has been removed, both
return `{:error, :missing_child_history}`. A live await with
no surviving child and no recorded outcome fails with the same reason.
An archived child root with a surviving continuation remains available
through its original ID.

Once an await has recorded the outcome, the parent can replay it and await
the same child again after pruning. A retry preserves the usable snapshot
prefix even when the snapshot included the failed activity. If the remaining
snapshot and events leave a gap before that failure, the retry returns
`{:error, :incomplete_retry_history}` without reopening the workflow.

Archiving a continued chain with `mix continuum.archive_continued_chains`
protects the same child chains. It removes expired predecessors in order,
starting with the oldest remaining cycle and stopping at the first one that
must be retained. This keeps every retained run linked to the current tail,
even when successive versions have different retention periods.
The task retains consumed delivery IDs on the surviving
tail and clears their payloads. Retrying a signal through the original root or
the live tail still returns `{:ok, :duplicate}`. Pruning the entire expired
chain removes these records. An archived ID stays reserved while a surviving
run references it as its root, predecessor or parent. Starting an unrelated
workflow with that ID returns `{:error, :already_exists}`.

Activity result keys and external start keys have a separate lifetime. They are
kept by default even after history is removed, preserving at-most-once ingress
and activity reuse:

```console
# Explicitly opt out of those guarantees for the selected batch
mix continuum.runs.prune --repo MyApp.Repo \
  --idempotency-policy delete --execute
```

Run the task repeatedly until a dry run reports zero chains. Each execution
locks the planned runs and rechecks the full chain membership, retention and
original completion cutoff before deleting anything. If a retry has created a
new cycle or a child moves to another parent while the pruner waits for locks,
`Continuum.Pruner.execute/2` returns `{:error, :plan_changed}`.
Generate a fresh plan to review the current chain.

On PostgreSQL, execute manual retries, pruning and chain archival at
`READ COMMITTED` (the PostgreSQL default). After acquiring a run lock,
these operations need to see any snapshot that committed while they
waited. A transaction with a fixed read view cannot see that snapshot.
Execution returns `:read_committed_required` without changing the caller's
isolation level. Start a fresh transaction at `READ COMMITTED` to retry.
Planning and read-only replay have separate isolation rules.

## Reusing an explicit run ID

A retained ingress key or activity result reserves its original UUID.
Starting unrelated work with that UUID returns `{:error, :already_exists}`
even in a different namespace. A duplicate request using the original
key can still return `{:ok, id, :existing}` after history expires.

Older deployments could reuse a UUID while a key was still retained. If a
key points at a run with a different namespace, workflow or key, duplicate
starts, archival of the conflicting root and pruning with `:delete` report
`:idempotency_conflict`. Verify ownership before removing any retained data.

Before removing an activity result, `:delete` checks the run and its completed
task. The module, key, sequence, result and originating task ID must agree.
Legacy results without a task ID still require consistent timestamps. A missing
or unreadable task or a cached result from a previous use of the UUID stops
the entire batch with `:idempotency_conflict`. You can still prune history
using `:keep`, which preserves all activity results and ingress keys.

When a root UUID is free but a derived child or continuation UUID remains
reserved, Continuum chooses another deterministic UUID and records it
atomically with the new run. Replay follows the recorded UUID.

Fresh installations index activity results by run ID. On an existing
installation, the following optional index speeds up the check at start
time when many results have accumulated.

```sql
CREATE INDEX IF NOT EXISTS continuum_activity_results_run_id_index
  ON continuum_activity_results (run_id);
```

For a busy PostgreSQL database, use `CREATE INDEX CONCURRENTLY IF NOT EXISTS`
outside a transaction to allow writes during the build.

## Dropping PostgreSQL event partitions

`mix continuum.partitions.drop_old --execute` checks each candidate again
under an exclusive lock on the event table and that monthly partition.
This lets a concurrent retry finish before cleanup decides whether a run
is still expired. The task requires `READ COMMITTED` for the final check.
It skips custom subpartitioned months. Plan cleanup for a quiet period
because event reads and writes can wait during the check and drop.
