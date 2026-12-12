defmodule Continuum.Observer.Router do
  @moduledoc """
  Router macro for mounting the optional Continuum Observer.

  Mount the Observer only inside an authenticated admin scope:

      import Continuum.Observer.Router

      scope "/admin" do
        pipe_through [:browser, :authenticate_admin]
        continuum_observer "/continuum", instance: :myapp_continuum
      end

  Continuum ships no built-in Observer authentication.
  """

  alias Continuum.Observer.Path

  @doc """
  Defines the Observer routes under `path`.

  Options:

    * `:instance` - Continuum instance name. Defaults to `Continuum`.
    * `:on_mount` - host authentication/authorization hooks passed to the
      LiveView session, including reconnects and replay diagnostics.
    * `:namespaces` - allowed namespace strings. Defaults to `:all`, for
      instance administrators. Restricted mounts hide instance-wide health.
    * `:read_only` - disable mutations on the server and in the UI.
      Defaults to `false`. A host hook can further restrict access via
      `:observer_namespaces` and `:observer_read_only` assigns. Set
      `:observer_operator` to identify the operator in activity retry audits.
    * `:layout` - Optional `{Module, :function}` LiveView layout passed through
      to `Phoenix.LiveView.Router.live_session/3`. Use this when you need a
      custom HTML chrome around the Observer (for example to load the LV.js
      client from a development demo).
  """
  defmacro continuum_observer(path, opts \\ []) do
    unless Code.ensure_loaded?(Phoenix.LiveView.Router) do
      raise ArgumentError,
            "Continuum.Observer requires phoenix_live_view. Add phoenix_live_view and phoenix_html to your app before mounting the Observer."
    end

    path = Macro.expand(path, __CALLER__)

    unless is_binary(path) do
      raise ArgumentError, "continuum_observer/2 expects a literal path string"
    end

    base = "/" <> (path |> String.trim() |> String.trim("/"))
    instance = Keyword.get(opts, :instance, Continuum)
    namespaces = Keyword.get(opts, :namespaces, :all)
    read_only = Keyword.get(opts, :read_only, false)

    layout =
      case Keyword.get(opts, :layout) do
        {module, template} -> {Macro.expand(module, __CALLER__), template}
        nil -> nil
      end

    layout_ast = Macro.escape(layout)
    on_mount = Keyword.get(opts, :on_mount, [])

    quote do
      scoped_base = Phoenix.Router.scoped_path(__MODULE__, unquote(base))

      session = %{
        "instance" => unquote(instance),
        "observer_path" => scoped_base,
        "namespaces" => unquote(namespaces),
        "read_only" => unquote(read_only)
      }

      live_session_opts =
        if unquote(layout_ast) do
          [session: session, layout: unquote(layout_ast), on_mount: unquote(on_mount)]
        else
          [session: session, on_mount: unquote(on_mount)]
        end

      Phoenix.LiveView.Router.live_session :"continuum_observer_#{:erlang.phash2(scoped_base)}",
                                           live_session_opts do
        Phoenix.LiveView.Router.live(
          unquote(base),
          Continuum.Observer.RunsLive,
          :index,
          as: :continuum_observer
        )

        Phoenix.LiveView.Router.live(
          unquote(Path.run(base, ":id")),
          Continuum.Observer.RunLive,
          :show,
          as: :continuum_observer_run
        )

        Phoenix.LiveView.Router.live(
          unquote(Path.schedules(base, nil)),
          Continuum.Observer.SchedulesLive,
          :index,
          as: :continuum_observer_schedules
        )

        Phoenix.LiveView.Router.live(
          unquote(Path.health(base)),
          Continuum.Observer.HealthLive,
          :show,
          as: :continuum_observer_health
        )
      end
    end
  end
end
