import Config

config :continuum_example_orders,
  ecto_repos: [ContinuumExampleOrders.Repo]

config :continuum_example_orders, ContinuumExampleOrders.Repo,
  database: System.get_env("PGDATABASE", "continuum_example_orders_dev"),
  hostname: "localhost",
  port: String.to_integer(System.get_env("PGPORT", "5432")),
  username: System.get_env("PGUSER", "postgres"),
  password: System.get_env("PGPASSWORD", "postgres"),
  stacktrace: true,
  show_sensitive_data_on_connection_error: true,
  pool_size: 10

config :continuum_example_orders, ContinuumExampleOrdersWeb.Endpoint,
  url: [host: "localhost"],
  http: [ip: {127, 0, 0, 1}, port: 4000],
  server: System.get_env("PHX_SERVER", "true") == "true",
  secret_key_base: String.duplicate("a", 64),
  render_errors: [formats: [json: ContinuumExampleOrdersWeb.ErrorJSON]],
  pubsub_server: ContinuumExampleOrders.PubSub,
  live_view: [signing_salt: "continuum"]

config :opentelemetry, :resource, service: %{name: "continuum_example_orders"}

config :opentelemetry,
  traces_exporter: :otlp

config :opentelemetry_exporter,
  otlp_protocol: :http_protobuf,
  otlp_endpoint: "http://localhost:4318"

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

if File.exists?(Path.join(__DIR__, "#{config_env()}.exs")) do
  import_config "#{config_env()}.exs"
end
