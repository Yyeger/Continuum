defmodule Continuum.Runtime.ScheduleClaim do
  @moduledoc false

  import Ecto.Query

  alias Continuum.Runtime.SQL
  alias Continuum.Schema.Schedule

  # A fresh engine must consume the exact claim inside the transaction
  # inserting the run, its ingress key and its initial lease. Any later
  # failure rolls the transition back along with those writes.
  def consume!(_repo, nil, _changeset), do: :ok

  def consume!(repo, {id, attempt}, changeset) do
    run = Ecto.Changeset.apply_changes(changeset)

    claim = %{
      id: id,
      run_id: run.id,
      attempt: attempt,
      workflow: run.workflow,
      version_hash: run.version_hash,
      namespace: run.namespace
    }

    unless run.idempotency_key == "schedule:#{id}" and mark_started(repo, claim) do
      repo.rollback(:stale_schedule_claim)
    end

    :ok
  end

  def mark_started(repo, claim, mode \\ :normal) do
    query =
      from(s in owned(claim),
        where: s.namespace == ^claim.namespace and s.workflow == ^claim.workflow,
        where: s.version_hash == ^claim.version_hash
      )

    attempt = if mode == :handoff, do: max(1, claim.attempt - 1), else: claim.attempt

    match?(
      {1, _},
      repo.update_all(query,
        set: [state: "started", started_at: SQL.utc_now(), last_error: nil, attempt: attempt]
      )
    )
  end

  def owned(claim) do
    from(s in Schedule,
      where: s.id == ^claim.id and s.run_id == ^claim.run_id,
      where: s.state == "starting" and s.attempt == ^claim.attempt
    )
  end
end
