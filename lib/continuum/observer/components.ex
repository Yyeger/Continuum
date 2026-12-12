if Code.ensure_loaded?(Phoenix.Component) do
  defmodule Continuum.Observer.Components do
    @moduledoc false

    use Phoenix.Component

    alias Continuum.Observer.Path

    attr(:scope, :map, required: true)
    attr(:namespace, :string, default: nil)
    attr(:active, :atom, required: true)
    attr(:flash, :map, required: true)

    def navigation(assigns) do
      ~H"""
      <nav class="co-nav" aria-label="Continuum Observer">
        <strong>Continuum</strong>
        <a href={Path.runs(@scope.path, @namespace)} aria-current={if @active == :runs, do: "page"}>Runs</a>
        <a href={Path.schedules(@scope.path, @namespace)} aria-current={if @active == :schedules, do: "page"}>Schedules</a>
        <a :if={@scope.allowed == :all} href={Path.health(@scope.path)} aria-current={if @active == :health, do: "page"}>Operational health</a>
        <span :if={@scope.read_only} class="co-read-only">Read only</span>
      </nav>
      <p :if={Phoenix.Flash.get(@flash, :error)} role="alert" class="co-alert">{Phoenix.Flash.get(@flash, :error)}</p>
      <p :if={Phoenix.Flash.get(@flash, :info)} role="status" class="co-notice">{Phoenix.Flash.get(@flash, :info)}</p>
      """
    end

    attr(:namespace, :string, required: true)
    attr(:namespaces, :list, required: true)

    def namespace_selector(assigns) do
      ~H"""
      <form :if={@namespaces != []} id="co-namespace" phx-change="namespace" class="co-toolbar">
        <label for="co-namespace-select">Namespace</label>
        <select id="co-namespace-select" name="namespace">
          <option :for={name <- @namespaces} value={name} selected={name == @namespace}>{name}</option>
        </select>
      </form>
      <p :if={@namespaces == []} class="co-empty">No namespaces available.</p>
      """
    end

    attr(:state, :atom, required: true)

    def state_badge(assigns) do
      ~H"""
      <span class={"co-badge co-badge-#{@state}"}><%= @state %></span>
      """
    end

    attr(:value, :any, default: nil)

    def timestamp(assigns) do
      ~H"""
      <span class="co-timestamp" title={exact_time(@value)}>{format_time(@value)}</span>
      """
    end

    attr(:payload, :any, required: true)

    def payload(assigns) do
      ~H"""
      <details class="co-payload">
        <summary>Payload</summary>
        <pre><%= Continuum.Observer.pretty(@payload) %></pre>
      </details>
      """
    end

    @doc "CSS class grouping an event type for timeline colouring."
    def event_class(type),
      do: "co-event co-event-#{Continuum.Observer.Components.event_kind(type)}"

    @doc false
    def event_kind(type) do
      case to_string(type) do
        "compensation_" <> _ -> "compensation"
        "child_" <> _ -> "child"
        "run_continued_as_new" -> "continued"
        "patched" -> "patched"
        "activity_" <> _ -> "activity"
        "signal_" <> _ -> "signal"
        "timer_" <> _ -> "timer"
        _ -> "default"
      end
    end

    defp exact_time(%DateTime{} = value), do: DateTime.to_iso8601(value)
    defp exact_time(_), do: nil

    defp format_time(nil), do: "-"
    defp format_time(%DateTime{} = value), do: Calendar.strftime(value, "%d %b %Y, %H:%M:%S UTC")
    defp format_time(%NaiveDateTime{} = value), do: NaiveDateTime.to_iso8601(value)
    defp format_time(value), do: to_string(value)
  end
else
  defmodule Continuum.Observer.Components do
    @moduledoc false

    def state_badge(assigns), do: assigns
    def timestamp(assigns), do: assigns
    def payload(assigns), do: assigns
    def event_class(_type), do: ""
    def event_kind(_type), do: "default"
  end
end
