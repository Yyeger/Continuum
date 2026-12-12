if Code.ensure_loaded?(Phoenix.LiveView) do
  defmodule Continuum.Observer.RunLive do
    @moduledoc false

    use Phoenix.LiveView

    import Continuum.Observer.Components

    alias Continuum.Observer.{Dashboard, Path, Scope}

    @impl true
    def mount(%{"id" => run_id}, session, socket) do
      scope = Scope.new(session, socket.assigns)
      namespace = Scope.run_namespace(scope, run_id)

      # Only consume state notifications. A per-run subscription would also
      # receive unredacted return values, even after a run ID is reused.
      if connected?(socket) && namespace do
        Continuum.Observer.subscribe_runs(instance: scope.instance)
      end

      socket =
        socket
        |> assign(
          scope: scope,
          instance: scope.instance,
          namespace: namespace,
          run_id: run_id,
          run: nil,
          signal_name: "",
          signal_payload: "{}",
          retry_plan: nil,
          replay_status: :idle,
          replay_report: nil
        )
        |> load_run()

      {:ok, socket}
    end

    @impl true
    def handle_info({:run_state_changed, run_id, _state}, %{assigns: %{run_id: run_id}} = socket) do
      {:noreply, load_run(socket)}
    end

    def handle_info({:run_state_changed, _id, _state}, socket), do: {:noreply, socket}

    @impl true
    def handle_event(_event, _params, %{assigns: %{run: nil}} = socket), do: {:noreply, socket}

    def handle_event(event, _params, %{assigns: %{signal_contracts: :unavailable}} = socket)
        when event in ["signal", "preview-retry", "confirm-retry"], do: {:noreply, socket}

    def handle_event(event, _params, %{assigns: %{scope: %{read_only: true}}} = socket)
        when event not in ["replay", "load-events", "load-children"], do: {:noreply, socket}

    def handle_event("preview-retry", %{"task_id" => id, "reason" => reason}, socket)
        when is_binary(reason) do
      socket = socket |> assign(:retry_plan, nil) |> clear_flash()

      case retry(socket, id, String.trim(reason), false) do
        {:ok, plan} ->
          {:noreply, assign(socket, :retry_plan, plan)}

        {:error, reason} ->
          {:noreply, put_flash(socket, :error, retry_error(reason))}
      end
    end

    def handle_event("dismiss-retry", _params, socket),
      do: {:noreply, assign(socket, :retry_plan, nil)}

    def handle_event("confirm-retry", _params, %{assigns: %{retry_plan: plan}} = socket)
        when not is_nil(plan) do
      socket = assign(socket, :retry_plan, nil)

      case retry(socket, plan.task_id, plan.reason, true) do
        {:ok, _} -> {:noreply, socket |> load_run() |> put_flash(:info, "Retry scheduled.")}
        {:error, reason} -> {:noreply, put_flash(socket, :error, retry_error(reason))}
      end
    end

    def handle_event("load-children", _params, %{assigns: %{child_cursor: cursor}} = socket)
        when not is_nil(cursor) do
      {:noreply, load_children(socket, cursor)}
    end

    def handle_event("cancel", _params, socket) do
      case Continuum.Observer.cancel_run(socket.assigns.run_id, options(socket)) do
        :ok ->
          {:noreply, load_run(socket)}

        {:error, reason} ->
          {:noreply, put_flash(socket, :error, "Cancel failed: #{inspect(reason)}")}
      end
    end

    def handle_event("signal", %{"signal" => %{"name" => name, "payload" => payload}}, socket)
        when is_binary(name) and is_binary(payload) do
      with {:ok, decoded} <- Continuum.Observer.decode_signal_payload(payload),
           :ok <-
             Continuum.Observer.send_signal(socket.assigns.run_id, name, decoded, options(socket)) do
        {:noreply,
         socket
         |> assign(:signal_name, "")
         |> assign(:signal_payload, "{}")
         |> load_run()}
      else
        {:error, reason} ->
          {:noreply, put_flash(socket, :error, "Signal failed: #{inspect(reason)}")}
      end
    end

    def handle_event("load-events", _params, socket) do
      {:noreply, load_more_events(socket)}
    end

    def handle_event("replay", _params, %{assigns: %{replay_status: :running}} = socket),
      do: {:noreply, socket}

    def handle_event("replay", _params, socket) do
      run_id = socket.assigns.run_id
      opts = options(socket)

      {:noreply,
       socket
       |> assign(:replay_status, :running)
       |> assign(:replay_report, nil)
       |> start_async(:replay, fn ->
         Continuum.Observer.replay_report(run_id, opts)
       end)}
    end

    def handle_event(_event, _params, socket), do: {:noreply, socket}

    @impl true
    def handle_async(:replay, {:ok, result}, socket) do
      {:noreply, socket |> assign(:replay_status, :finished) |> assign(:replay_report, result)}
    end

    def handle_async(:replay, {:exit, _reason}, socket) do
      {:noreply,
       socket
       |> assign(:replay_status, :finished)
       |> assign(:replay_report, {:error, :replay_failed})}
    end

    @impl true
    def render(assigns) do
      ~H"""
      <main class="co-shell">
        <.navigation scope={@scope} namespace={@namespace} active={:runs} flash={@flash} />
        <%= if @run do %>
          <header class="co-header">
            <div>
              <h1>{String.trim_leading(@run.workflow, "Elixir.")}</h1>
              <p>{@namespace} / <code>{@run_id}</code></p>
            </div>
            <span :if={@waiting}>Waiting for {String.downcase(@waiting)}</span>
            <.state_badge state={@run.state} />
          </header>
          <section class="co-grid">
            <div><span>Started</span><.timestamp value={@run.started_at} /></div>
            <div><span>Completed</span><.timestamp value={@run.completed_at} /></div>
            <div><span>Lease owner</span><code><%= @run.lease_owner || "-" %></code></div>
            <div><span>Lease acquired</span><.timestamp value={@run.lease_acquired_at} /></div>
            <div><span>Lease heartbeat</span><.timestamp value={@run.lease_heartbeat_at} /></div>
            <div><span>Lease expires</span><.timestamp value={@run.lease_expires_at} /></div>
            <div><span>Retention</span><.timestamp value={@run.retention_until} /></div>
            <div><span>Next wakeup</span><.timestamp value={@run.next_wakeup_at} /></div>
          </section>

          <section :if={@relatives != [] || @children != []} class="co-lineage">
            <h2>Execution tree</h2>
            <div :for={{relation, id} <- @relatives}>
              <span>{relation}</span>
              <a href={Path.run(@scope.path, id)}><code>{id}</code></a>
            </div>
            <div class="co-child" :for={child <- @children}>
              <span>Child</span>
              <a href={Path.run(@scope.path, child.id)}>{String.trim_leading(child.workflow, "Elixir.")} <code>{child.id}</code></a>
              <.state_badge state={child.state} />
            </div>
            <button :if={@child_cursor} phx-click="load-children">More children</button>
          </section>

          <p :if={@signal_contracts == :unavailable} id="co-version-warning" role="status">
            This workflow version is unavailable on this node. Load the recorded version to send signals or retry activities.
          </p>

          <section class="co-actions" :if={!@scope.read_only && @run.state in [:running, :suspended]}>
            <button id="co-cancel-run" phx-click="cancel" class="co-secondary" data-confirm="Cancel this workflow run?">Cancel run</button>

            <form :if={@signal_contracts != :unavailable} id="co-signal-form" phx-submit="signal" class="co-signal-form">
              <select :if={is_map(@signal_contracts)} name="signal[name]" aria-label="Signal name">
                <option value="">Select signal</option>
                <option :for={{name, validator} <- @signal_contracts} value={name}>
                  <%= name %> (<%= inspect(validator) %>)
                </option>
              </select>
              <input :if={is_nil(@signal_contracts)} name="signal[name]" aria-label="Signal name" value={@signal_name} placeholder="signal name" />
              <textarea aria-label="Signal payload (JSON)" name="signal[payload]" rows="3"><%= @signal_payload %></textarea>
              <button type="submit">Send signal</button>
            </form>
          </section>

          <section :if={@activities != []}>
            <h2>Activities</h2>
            <ol class="co-timeline co-activities">
              <%= for activity <- @activities do %>
                <li>
                  <header>
                    <strong :if={activity_name(activity.mfa)}>{activity_name(activity.mfa)}</strong>
                    <code><%= activity.id %></code>
                    <strong><%= activity.state %></strong>
                    <span>attempt <%= activity.attempt %></span>
                  </header>
                  <form :if={!@scope.read_only && @signal_contracts != :unavailable && @run.state == :failed && activity.state in [:discarded, :dead_lettered]}
                        id={"co-retry-#{activity.id}"} class="co-toolbar" phx-submit="preview-retry">
                    <input type="hidden" name="task_id" value={activity.id} />
                    <input name="reason" placeholder="Reason for retry" aria-label="Reason for retry" maxlength="500" required />
                    <button>Preview retry</button>
                  </form>
                  <section :if={@retry_plan && @retry_plan.task_id == activity.id} id="co-retry-plan" class="co-repair-confirm">
                    <div>
                      <h3>Retry this activity?</h3>
                      <p>This reopens the failed run and schedules a new task. Check for external side effects before retrying.</p>
                      <p>Operator <strong>{@retry_plan.operator}</strong> · {@retry_plan.reason}</p>
                      <p>Timeout {@retry_plan.retry_policy.timeout_ms} ms</p>
                      <p :if={Map.get(@retry_plan.retry_policy, :heartbeat_timeout_ms)}>Heartbeat timeout {@retry_plan.retry_policy.heartbeat_timeout_ms} ms</p>
                      <pre>{Continuum.Observer.pretty(@retry_plan.retry_policy.retry)}</pre>
                    </div>
                    <button id="co-confirm-retry" phx-click="confirm-retry">Confirm retry</button>
                    <button class="co-secondary" phx-click="dismiss-retry">Dismiss</button>
                  </section>
                  <div :if={activity.last_heartbeat_at}>
                    <span>Last heartbeat</span>
                    <.timestamp value={activity.last_heartbeat_at} />
                    <.payload payload={activity.heartbeat_details} />
                  </div>
                </li>
              <% end %>
            </ol>
          </section>

          <section>
            <h2>Execution timeline</h2>
            <ol class="co-timeline">
              <%= for event <- @events do %>
                <li class={event_class(event.type)}>
                  <header>
                    <code>#<%= event.seq %></code>
                    <strong><%= event.type %></strong>
                    <.timestamp value={event.inserted_at} />
                  </header>
                  <.payload payload={event.payload} />
                  <div class="co-attempt" :for={attempt <- Map.get(@attempts, event.seq, [])}>
                    Attempt {attempt.attempt} · {attempt.outcome}
                    <.timestamp value={attempt.at} />
                  </div>
                </li>
              <% end %>
            </ol>
            <button :if={@event_cursor} id="co-load-events" phx-click="load-events">Load more events</button>
          </section>
          <section id="co-replay">
            <h2>Replay diagnostics</h2>
            <p>Compare recorded history with the run's workflow code. Replay does not execute activities or change the run.</p>
            <button id="co-replay-run" phx-click="replay" disabled={@replay_status == :running}>
              <%= if @replay_status == :running, do: "Replaying…", else: "Replay history" %>
            </button>
            <%= case @replay_report do %>
              <% {:ok, report} -> %>
                <dl id="co-replay-result">
                  <dt>Outcome</dt><dd><%= report.outcome %></dd>
                  <dt>Workflow version</dt><dd><code><%= report.version_hash %></code></dd>
                  <dt>Resolved code</dt><dd><code><%= inspect(report.entrypoint) %></code></dd>
                  <dt>Events loaded</dt><dd><%= report.event_count %></dd>
                  <dt>Snapshot</dt><dd><%= if report.snapshot, do: "Used through event #{report.snapshot.through_seq}", else: "Not used" %></dd>
                  <dt>Stored result agreement</dt><dd><%= agreement(report.agrees_with_stored_result?) %></dd>
                </dl>
                <pre id="co-replay-detail"><%= Continuum.Observer.pretty(report.detail) %></pre>
              <% {:error, reason} -> %>
                <p id="co-replay-error" role="alert">Replay unavailable: <%= Continuum.Observer.pretty(reason) %></p>
              <% nil -> %>
            <% end %>
          </section>

        <% else %>
          <p class="co-empty">Run not found.</p>
        <% end %>
      </main>
      """
    end

    defp agreement(true), do: "Matches"
    defp agreement(false), do: "Does not match"
    defp agreement(nil), do: "Not applicable"

    defp options(socket),
      do: [instance: socket.assigns.instance, namespace: socket.assigns.namespace]

    defp activity_name({module, fun, args})
         when is_atom(module) and is_atom(fun) and is_list(args),
         do: "#{inspect(module)}.#{fun}/#{length(args)}"

    defp activity_name(_redacted), do: nil

    defp retry(socket, task_id, reason, execute) do
      assigns = socket.assigns

      if byte_size(reason) in 1..500 and Enum.any?(assigns.activities, &(&1.id == task_id)) and
           Scope.run_namespace(assigns.scope, assigns.run_id) == assigns.namespace do
        Continuum.ActivityOperations.retry(task_id,
          instance: assigns.instance,
          operator: assigns.scope.operator,
          reason: reason,
          execute: execute
        )
      else
        {:error, :invalid_retry}
      end
    end

    defp retry_error(:invalid_retry), do: "Select a task and enter a reason (up to 500 bytes)."

    defp retry_error(reason) when is_atom(reason),
      do: "Retry unavailable: " <> String.replace(to_string(reason), "_", " ")

    defp retry_error(_), do: "Retry unavailable. Refresh the run and review the activity state."

    defp load_run(%{assigns: %{namespace: nil}} = socket), do: socket

    defp load_run(socket) do
      instance = socket.assigns.instance
      opts = options(socket)

      with {:ok, %{id: run_id} = run} <- Continuum.Observer.get_run(socket.assigns.run_id, opts),
           {:ok, event_page} <- Continuum.Observer.list_events(run_id, opts),
           {:ok, activities} <- Continuum.Observer.list_activity_tasks(run_id, opts),
           {:ok, signal_contracts} <- load_contracts(run_id, opts) do
        socket
        |> assign(
          run: run,
          run_id: run_id,
          events: event_page.entries,
          event_cursor: event_page.next_cursor,
          activities: activities,
          signal_contracts: signal_contracts,
          retry_plan: if(signal_contracts != :unavailable, do: socket.assigns.retry_plan),
          attempts: Dashboard.attempts(instance, run, event_page.entries),
          waiting: Dashboard.waits(instance, [run])[run_id],
          relatives: Dashboard.relatives(instance, run),
          children: [],
          child_cursor: nil
        )
        |> load_children(nil)
      else
        {:error, :not_found} -> assign(socket, :run, nil)
        {:error, _} -> socket |> assign(:run, nil) |> put_flash(:error, "Run data unavailable.")
      end
    end

    defp load_contracts(run_id, opts) do
      case Continuum.Observer.signal_contracts(run_id, opts) do
        {:error, :unknown_version} -> {:ok, :unavailable}
        result -> result
      end
    end

    defp load_children(socket, cursor) do
      opts =
        [
          where: [{:eq, :parent_run_id, socket.assigns.run_id}],
          cursor: cursor,
          include_payloads: false
        ] ++ options(socket)

      case Continuum.Observer.list_runs(opts) do
        {:ok, page} ->
          assign(socket,
            children: socket.assigns.children ++ page.entries,
            child_cursor: page.next_cursor
          )

        {:error, _} ->
          put_flash(socket, :error, "Child workflows unavailable.")
      end
    end

    defp load_more_events(%{assigns: %{event_cursor: nil}} = socket), do: socket

    defp load_more_events(socket) do
      opts = Keyword.put(options(socket), :after_seq, socket.assigns.event_cursor)

      case Continuum.Observer.list_events(socket.assigns.run_id, opts) do
        {:ok, event_page} ->
          attempts =
            Dashboard.attempts(socket.assigns.instance, socket.assigns.run, event_page.entries)

          socket
          |> assign(:attempts, Map.merge(socket.assigns.attempts, attempts))
          |> assign(:events, socket.assigns.events ++ event_page.entries)
          |> assign(:event_cursor, event_page.next_cursor)

        {:error, reason} ->
          put_flash(socket, :error, "Observer event query failed: #{inspect(reason)}")
      end
    end
  end
else
  defmodule Continuum.Observer.RunLive do
    @moduledoc false

    def mount(_params, _session, _socket), do: raise_missing_live_view!()
    def handle_event(_event, _params, socket), do: {:noreply, socket}
    def handle_info(_message, socket), do: {:noreply, socket}

    defp raise_missing_live_view! do
      raise "Continuum.Observer requires phoenix_live_view and phoenix_html"
    end
  end
end
