# Signal Contracts

Workflows can close their external signal surface by declaring accepted names
and payload validators:

```elixir
defmodule MyApp.ApprovalFlow do
  use Continuum.Workflow,
    version: 1,
    signals: [approved: :map, rejected: {MyApp.Signals, :valid_rejection?}]

  def run(_input) do
    await(signal(:approved))
  end
end
```

Built-in validators are `:any`, `:atom`, `:binary`, `:boolean`, `:integer`,
`:list`, `:map`, and `:number`. An MFA validator is written as
`{Module, :function}` and receives the payload. It may return `true` or `:ok`
to accept, and `false` or `{:error, reason}` to reject.

Once `:signals` is present, delivery rejects undeclared names and invalid
payloads before writing the signal mailbox. Literal `await(signal(:name))`
calls are checked during compilation, catching spelling mistakes before a
workflow version is deployed. Dynamic signal names remain possible but are
checked at delivery time.

On PostgreSQL and SQLite, a signal validated for a pruned run returns
`{:error, :not_found}` if the ID has been reused before the mailbox write.
If the workflow continues into a different version during validation,
the successor's contract is checked before delivery. Validators should
therefore tolerate repeated calls.

Workflows that omit `:signals` retain the open signal behavior used by earlier
Continuum releases. Observer reads the exact contract from the run's journaled
workflow version and presents declared names in its signal form.

## Waiting for several signals

```elixir
defmodule MyApp.PaymentFlow do
  use Continuum.Workflow, signals: [paid: :integer, cancelled: :atom, failed: :binary]

  def run(_order) do
    case await_any([:paid, :cancelled, :failed], timeout: minutes(15)) do
      {:paid, cents} -> {:ship, cents}
      {:cancelled, reason} -> {:cancel, reason}
      {:failed, code} -> {:payment_error, code}
      :timeout -> :expire
    end
  end
end
```

Pass a nonempty list of distinct atoms. The compiler checks literal names
against declared contracts. Dynamic lists are checked when the workflow
reaches the wait. Omit `:timeout` to wait indefinitely, or supply a
nonnegative millisecond duration. A zero timeout checks for queued messages.

The oldest matching message wins, ordered by insertion timestamp and then
mailbox row ID on durable journals. PostgreSQL uses the database clock for both
the deadline and the delivery timestamp. A timed wait only accepts rows timestamped
before the recorded deadline. A timely message can therefore win even if
the worker restarts after the deadline. Other messages, including later
arrivals, remain available for subsequent waits.

The journal stores one `signal_awaited` event with the candidate list and
at most one timer. The next event records either the winning signal or the
timer firing. Replay uses that pair or its snapshot, without reading the
mailbox. Changing the candidate list or timeout changes replay identity.
Deploy the new runtime to every worker before using this effect and retain
old [workflow versions](workflow-versioning.md) for existing runs.
