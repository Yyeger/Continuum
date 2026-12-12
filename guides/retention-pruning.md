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
After the parent finishes, prune the child chain first. The parent becomes
eligible in a later batch once no child references remain.

Archiving a continued chain with `mix continuum.archive_continued_chains`
removes expired predecessors. It retains consumed delivery IDs on the surviving
tail and clears their payloads. Retrying a signal through the original root or
the live tail still returns `{:ok, :duplicate}`. Pruning the entire expired
chain removes these records.

Activity result keys and external start keys have a separate lifetime. They are
kept by default even after history is removed, preserving at-most-once ingress
and activity reuse:

```console
# Explicitly opt out of those guarantees for the selected batch
mix continuum.runs.prune --repo MyApp.Repo \
  --idempotency-policy delete --execute
```

Run the task repeatedly until a dry run reports zero chains. Each execution
re-locks and revalidates its plan before deleting anything.
