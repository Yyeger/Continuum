if Code.ensure_loaded?(Phoenix.LiveView) do
  defmodule Continuum.Observer.SchedulesLive do
    @moduledoc false

    use Phoenix.LiveView

    import Continuum.Observer.Components
    alias Continuum.Observer.{Dashboard, Path, Scope}
    alias Continuum.Schedules

    @impl true
    def mount(_params, session, socket) do
      scope = Scope.new(session, socket.assigns)
      {:ok, assign(socket, scope: scope, namespaces: Scope.choices(scope))}
    end

    @impl true
    def handle_params(params, _uri, socket) do
      namespace = Scope.select_namespace(socket.assigns.namespaces, params["namespace"])

      {:noreply,
       socket
       |> assign(namespace: namespace, cursor: nil, stack: [], preview: nil)
       |> load_schedules()}
    end

    @impl true
    def handle_event("namespace", %{"namespace" => name}, socket) do
      namespace = Scope.select_namespace(socket.assigns.namespaces, name)
      {:noreply, push_patch(socket, to: Path.schedules(socket.assigns.scope.path, namespace))}
    end

    def handle_event(_event, _params, %{assigns: %{namespace: nil}} = socket),
      do: {:noreply, socket}

    def handle_event("refresh", _params, socket), do: {:noreply, load_schedules(socket)}

    def handle_event("next", _params, %{assigns: %{schedules: %{next: next}}} = socket)
        when not is_nil(next) do
      stack = [socket.assigns.cursor | socket.assigns.stack]
      {:noreply, socket |> assign(cursor: next, stack: stack, preview: nil) |> load_schedules()}
    end

    def handle_event("previous", _params, %{assigns: %{stack: [prev | stack]}} = socket) do
      {:noreply, socket |> assign(cursor: prev, stack: stack, preview: nil) |> load_schedules()}
    end

    def handle_event(
          "preview",
          %{"definition_id" => id, "from" => first, "until" => last},
          socket
        )
        when is_binary(first) and is_binary(last) do
      result =
        with true <- listed?(socket, id),
             {:ok, from_at} <- parse_utc(first),
             {:ok, until_at} <- parse_utc(last) do
          Schedules.backfill(
            id,
            DateTime.from_naive!(from_at, "Etc/UTC", Calendar.UTCOnlyTimeZoneDatabase),
            DateTime.from_naive!(until_at, "Etc/UTC", Calendar.UTCOnlyTimeZoneDatabase),
            options(socket)
          )
        else
          _ -> {:error, :invalid_range}
        end

      {:noreply, assign(socket, preview: {id, result})}
    end

    def handle_event(event, %{"id" => id}, %{assigns: %{scope: %{read_only: false}}} = socket)
        when event in ["pause", "resume"] do
      result =
        with true <- listed?(socket, id) do
          case event do
            "pause" -> Schedules.pause_recurring(id, options(socket))
            "resume" -> Schedules.resume_recurring(id, options(socket))
          end
        end

      if result == :ok do
        {:noreply, socket |> clear_flash() |> assign(:preview, nil) |> load_schedules()}
      else
        {:noreply,
         put_flash(socket, :error, "Schedule unavailable. Refresh to see the latest definitions.")}
      end
    end

    def handle_event(_event, _params, socket), do: {:noreply, socket}

    @impl true
    def render(assigns) do
      ~H"""
      <main class="co-shell">
        <.navigation scope={@scope} namespace={@namespace} active={:schedules} flash={@flash} />
        <header class="co-header">
          <div>
            <h1>Schedules</h1>
            <p>Start times are shown in UTC. Cron rules use the listed time zone.</p>
          </div>
          <.namespace_selector namespace={@namespace} namespaces={@namespaces} />
          <button phx-click="refresh" class="co-secondary">Refresh</button>
        </header>
        <%= if @namespace do %>
          <section>
            <h2>Recurring workflows</h2>
            <p class="co-empty" :if={@schedules.definitions == []}>No recurring workflows in this namespace.</p>
            <article :for={item <- @schedules.definitions} class="co-definition" id={"co-definition-#{item.id}"}>
              <header class="co-header">
                <div>
                  <h3>{workflow_name(item.workflow)}</h3>
                  <code>{item.id}</code>
                </div>
                <span>{item.state}</span>
                <button :if={!@scope.read_only && item.state == "active"} phx-click="pause" phx-value-id={item.id}>Pause</button>
                <button :if={!@scope.read_only && item.state == "paused"} phx-click="resume" phx-value-id={item.id}>Resume</button>
              </header>
              <div class="co-grid">
                <div :if={is_nil(item.cron_expression)}><span>Interval</span>{item.every_ms} ms</div>
                <div :if={item.cron_expression}><span>Cron</span><code>{item.cron_expression}</code></div>
                <div :if={item.cron_expression}><span>Time zone</span>{item.time_zone}</div>
                <div class={item.cron_expression && "co-calendar-next"}><span>Next occurrence</span><.timestamp value={item.next_occurrence_at} /></div>
                <div><span>Overlap</span>{String.capitalize(item.overlap_policy)}</div>
                <div><span>Missed occurrences</span>{if item.missed_policy == "catch_up", do: "Catch up", else: "Run latest"}</div>
              </div>
              <p :if={item.last_error} class="co-alert" role="alert">Last schedule error: {item.last_error}</p>
              <details open={match?({id, _} when id == item.id, @preview)}>
                <summary>Preview a backfill</summary>
                <p>Choose a past range of up to 100 occurrences. Previewing leaves the schedule unchanged.</p>
                <form id={"co-preview-#{item.id}"} class="co-toolbar" phx-submit="preview">
                  <input type="hidden" name="definition_id" value={item.id} />
                  <label>From (UTC) <input name="from" type="datetime-local" step="any" required /></label>
                  <label>Through (UTC) <input name="until" type="datetime-local" step="any" required /></label>
                  <button>Preview backfill</button>
                </form>
                <%= case @preview do %>
                  <% {id, {:ok, result}} when id == item.id -> %>
                    <div class="co-preview">
                      <p :if={result.entries == []}>No occurrences in this range.</p>
                      <p :for={entry <- result.entries}><code>{DateTime.to_iso8601(entry.occurrence_at)}</code> {entry.status}</p>
                    </div>
                  <% {id, {:error, reason}} when id == item.id -> %>
                    <p class="co-alert" role="alert">{preview_error(reason)}</p>
                  <% _ -> %>
                <% end %>
              </details>
            </article>
            <footer class="co-pagination" :if={@stack != [] || @schedules.next}>
              <button phx-click="previous" disabled={@stack == []}>Previous</button>
              <span>Page {length(@stack) + 1}</span>
              <button phx-click="next" disabled={is_nil(@schedules.next)}>Next</button>
            </footer>
          </section>
          <section>
            <h2>Upcoming starts</h2>
            <p class="co-empty" :if={@schedules.queued == []}>No pending starts.</p>
            <div class="co-table-wrap" :if={@schedules.queued != []}>
              <table class="co-table co-runs">
                <caption>Next 25 one-shot schedules and queued occurrences</caption>
                <thead><tr><th>Workflow and schedule ID</th><th>Scheduled</th><th>State</th><th>Attempts</th></tr></thead>
                <tbody>
                  <tr :for={item <- @schedules.queued}>
                    <td>{String.trim_leading(item.workflow, "Elixir.")}<code>{item.id}</code></td>
                    <td data-label="Scheduled"><.timestamp value={item.scheduled_at} /></td>
                    <td data-label="State">{item.state}</td><td data-label="Attempts">{item.attempt}</td>
                  </tr>
                </tbody>
              </table>
            </div>
          </section>
        <% end %>
      </main>
      """
    end

    # Let narrow screens wrap at module boundaries. Only the separator is HTML.
    defp workflow_name(name) do
      name
      |> String.trim_leading("Elixir.")
      |> String.split(".")
      |> Enum.intersperse(Phoenix.HTML.raw(".<wbr>"))
    end

    # HTML datetime-local inputs omit seconds when they are zero.
    defp parse_utc(value) when byte_size(value) == 16, do: parse_utc(value <> ":00")
    defp parse_utc(value), do: NaiveDateTime.from_iso8601(value)

    defp preview_error(:too_many_occurrences),
      do: "Choose a range covering at most 100 occurrences."

    defp preview_error(:range_not_historical),
      do: "End the range before the next occurrence and no later than now."

    defp preview_error(_), do: "Preview unavailable. Check the range and refresh the schedule."

    defp listed?(socket, id), do: Enum.any?(socket.assigns.schedules.definitions, &(&1.id == id))

    defp options(socket),
      do: [instance: socket.assigns.scope.instance, namespace: socket.assigns.namespace]

    defp load_schedules(%{assigns: %{namespace: nil}} = socket),
      do: assign(socket, :schedules, nil)

    defp load_schedules(socket) do
      assigns = socket.assigns

      assign(
        socket,
        :schedules,
        Dashboard.schedules(assigns.scope.instance, assigns.namespace, assigns.cursor)
      )
    end
  end
else
  defmodule Continuum.Observer.SchedulesLive do
    @moduledoc false

    def mount(_params, _session, _socket),
      do: raise("Continuum.Observer requires phoenix_live_view and phoenix_html")
  end
end
