defmodule Continuum.Schema.Run do
  @moduledoc false
  use Ecto.Schema

  @primary_key {:id, :binary_id, autogenerate: false}
  @foreign_key_type :binary_id

  schema "continuum_runs" do
    # A caller-supplied run ID can be reused after pruning. Each physical
    # start, including children and continuations, gets its own identity.
    field(:start_id, :binary, autogenerate: {Ecto.UUID, :bingenerate, []})
    field(:workflow, :string)
    field(:version_hash, :binary)
    field(:namespace, :string, default: "default")
    field(:idempotency_key, :string)
    field(:state, :string)
    field(:input, :binary)
    field(:attributes, :map, default: %{})
    field(:result, :binary)
    field(:error, :binary)
    field(:error_stacktrace, :binary)
    field(:trace_context, :binary)
    field(:started_at, :utc_datetime_usec)
    field(:completed_at, :utc_datetime_usec)
    field(:lease_owner, :string)
    field(:lease_token, :integer)
    field(:lease_acquired_at, :utc_datetime_usec)
    field(:lease_heartbeat_at, :utc_datetime_usec)
    field(:lease_expires_at, :utc_datetime_usec)
    field(:next_wakeup_at, :utc_datetime_usec)
    field(:retention_until, :utc_datetime_usec)
    field(:cancel_requested_at, :utc_datetime_usec)
    field(:parent_run_id, :binary_id)
    field(:parent_command_id, :binary)
    field(:correlation_id, :binary_id)
    field(:continued_from_run_id, :binary_id)
  end
end
