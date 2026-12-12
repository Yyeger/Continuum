if Code.ensure_loaded?(Phoenix.LiveView) do
  defmodule Continuum.Observer.RunsLive do
    @moduledoc false

    use Phoenix.LiveView

    import Continuum.Observer.Components
    alias Continuum.Observer.{Dashboard, Path, Scope}

    @refresh_ms 75

    @impl true
    def mount(params, session, socket) do
      scope = Scope.new(session, socket.assigns)

      if connected?(socket) do
        Continuum.Observer.subscribe_runs(instance: scope.instance)
      end

      socket =
        socket
        |> assign(:scope, scope)
        |> assign(:namespaces, Scope.choices(scope))
        |> assign(:counts, %{})
        |> assign(:waits, %{})
        |> assign(:refresh_ref, nil)
        |> assign(:runs, [])
        |> assign(:cursor, nil)
        |> assign(:cursor_stack, [])
        |> assign(:next_cursor, nil)
        |> assign_filters(params)

      {:ok, socket}
    end

    @impl true
    def handle_params(params, _uri, socket) do
      namespace = Scope.select_namespace(socket.assigns.namespaces, params["namespace"])
      {:noreply, socket |> assign(:namespace, namespace) |> assign_filters(params) |> load_runs()}
    end

    @impl true
    def handle_event("namespace", %{"namespace" => name}, socket) do
      namespace = Scope.select_namespace(socket.assigns.namespaces, name)
      {:noreply, push_patch(socket, to: Path.runs(socket.assigns.scope.path, namespace))}
    end

    def handle_event("state", %{"state" => state}, socket) when is_binary(state) do
      filters = %{
        "state" => state,
        "search" => socket.assigns.search,
        "workflow" => socket.assigns.workflow
      }

      {:noreply, socket |> assign_filters(filters) |> load_runs()}
    end

    def handle_event("filter", %{"filters" => filters}, socket) do
      {:noreply, socket |> assign_filters(filters) |> load_runs()}
    end

    def handle_event("page", %{"direction" => "next"}, socket) do
      {:noreply,
       socket
       |> assign(:cursor_stack, [socket.assigns.cursor | socket.assigns.cursor_stack])
       |> assign(:cursor, socket.assigns.next_cursor)
       |> load_runs()}
    end

    def handle_event("page", %{"direction" => "previous"}, socket) do
      case socket.assigns.cursor_stack do
        [cursor | rest] ->
          {:noreply,
           socket |> assign(:cursor, cursor) |> assign(:cursor_stack, rest) |> load_runs()}

        [] ->
          {:noreply, socket}
      end
    end

    @impl true
    def handle_info({:run_state_changed, _run_id, _state}, socket) do
      {:noreply, schedule_refresh(socket)}
    end

    def handle_info(:refresh_runs, socket) do
      {:noreply, socket |> assign(:refresh_ref, nil) |> load_runs()}
    end

    @impl true
    def render(assigns) do
      ~H"""
      <main class="co-shell">
        <.navigation scope={@scope} namespace={@namespace} active={:runs} flash={@flash} />
        <header class="co-header">
          <div>
            <h1>Workflow runs</h1>
            <p>Instance <code>{inspect(@scope.instance)}</code></p>
          </div>
          <.namespace_selector namespace={@namespace} namespaces={@namespaces} />
        </header>

        <section id="co-counts" aria-label="Filter by run state">
          <button :for={state <- ~w(running suspended failed completed cancelled)}
                  id={"co-count-#{state}"} phx-click="state" phx-value-state={if @state == state, do: "", else: state}
                  aria-pressed={to_string(@state == state)} class={"co-badge-#{state}"}>
            <span>{String.capitalize(state)}</span>
            <strong>{Map.get(@counts, state, 0)}</strong>
          </button>
        </section>

        <form id="co-runs-filter" phx-change="filter" class="co-toolbar">
          <input type="search" name="filters[search]" value={@search} placeholder="Run ID or workflow" aria-label="Run ID or workflow" phx-debounce="250" />
          <select name="filters[state]" aria-label="State">
            <option value="" selected={@state in [nil, ""]}>All states</option>
            <%= for state <- ~w(running suspended completed failed cancelled) do %>
              <option value={state} selected={@state == state}><%= state %></option>
            <% end %>
          </select>
          <input type="search" name="filters[workflow]" value={@workflow} placeholder="Workflow" aria-label="Workflow" phx-debounce="250" />
        </form>

        <section class="co-table-wrap">
          <table class="co-table co-runs">
            <thead>
              <tr>
                <th>Workflow and run ID</th>
                <th>State</th>
                <th>Waiting for</th>
                <th>Started</th>
                <th>Completed</th>
              </tr>
            </thead>
            <tbody>
              <%= if @runs == [] do %>
                <tr><td colspan="5" class="co-empty">No runs found.</td></tr>
              <% else %>
                <%= for run <- @runs do %>
                  <tr>
                    <td><a href={Path.run(@scope.path, run.run_id)}>{String.trim_leading(run.workflow, "Elixir.")}<code>{run.run_id}</code></a></td>
                    <td data-label="State"><.state_badge state={run.state} /></td>
                    <td data-label="Waiting for">{@waits[run.run_id] || "–"}</td>
                    <td data-label="Started"><.timestamp value={run.started_at} /></td>
                    <td data-label="Completed"><.timestamp value={run.completed_at} /></td>
                  </tr>
                <% end %>
              <% end %>
            </tbody>
          </table>
        </section>

        <footer class="co-pagination">
          <button phx-click="page" phx-value-direction="previous" disabled={@cursor_stack == []}>Previous</button>
          <span>Page <%= length(@cursor_stack) + 1 %></span>
          <button phx-click="page" phx-value-direction="next" disabled={is_nil(@next_cursor)}>Next</button>
        </footer>
      </main>
      """
    end

    defp assign_filters(socket, params) do
      socket
      |> assign(:cursor, nil)
      |> assign(:cursor_stack, [])
      |> assign(:search, filter(params["search"]))
      |> assign(:state, filter(params["state"]))
      |> assign(:workflow, filter(params["workflow"]))
    end

    defp filter(value) when is_binary(value), do: value
    defp filter(_), do: ""

    defp load_runs(%{assigns: %{namespace: nil}} = socket), do: socket

    defp load_runs(socket) do
      instance = socket.assigns.scope.instance

      opts = [
        instance: instance,
        namespace: socket.assigns.namespace,
        include_payloads: false,
        search: socket.assigns.search,
        state: socket.assigns.state,
        workflow: socket.assigns.workflow,
        cursor: socket.assigns.cursor
      ]

      with {:ok, page} <- Continuum.Observer.list_runs(opts),
           {:ok, counts} <- Continuum.Query.counts_by_state(Keyword.delete(opts, :state)) do
        socket
        |> assign(:runs, page.entries)
        |> assign(:counts, counts)
        |> assign(:waits, Dashboard.waits(instance, page.entries))
        |> assign(:next_cursor, page.next_cursor)
      else
        {:error, reason} ->
          socket
          |> assign(:runs, [])
          |> assign(:next_cursor, nil)
          |> put_flash(:error, "Observer query failed: #{inspect(reason)}")
      end
    end

    defp schedule_refresh(%{assigns: %{refresh_ref: nil}} = socket) do
      assign(socket, :refresh_ref, Process.send_after(self(), :refresh_runs, @refresh_ms))
    end

    defp schedule_refresh(socket), do: socket
  end
else
  defmodule Continuum.Observer.RunsLive do
    @moduledoc false

    def mount(_params, _session, _socket), do: raise_missing_live_view!()
    def handle_params(_params, _uri, socket), do: {:noreply, socket}
    def handle_event(_event, _params, socket), do: {:noreply, socket}
    def handle_info(_message, socket), do: {:noreply, socket}

    defp raise_missing_live_view! do
      raise "Continuum.Observer requires phoenix_live_view and phoenix_html"
    end
  end
end
