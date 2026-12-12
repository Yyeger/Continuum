defmodule Continuum.Activity do
  @moduledoc """
  Defines an activity — the only place where side effects are allowed.

      defmodule Payments.Charge do
        use Continuum.Activity,
          retry: [max_attempts: 5, backoff: :exponential, base_ms: 500],
          timeout: {:seconds, 30}

        @impl true
        def run(order_id, amount) do
          Stripe.charge(order_id, amount)
        end
      end

  Activities are not subject to the determinism scanner — they can do
  arbitrary I/O, talk to NIFs, raise, etc. Their return value is journaled
  on first success and replayed on workflow resume. Results therefore must not
  contain PIDs, references, ports, or functions; an invalid result becomes a
  non-retryable activity failure with a path-aware
  `Continuum.DurableTermError`.

  Execution policy is normalized by `Continuum.Activity.Policy`. Invalid
  module defaults fail compilation; invalid call-site overrides or
  idempotency keys fail the workflow before durable work is scheduled.

  Set `context: true, heartbeat_timeout: {:seconds, 10}` to require progress
  during each durable attempt. Call `Continuum.Activity.Context.heartbeat/2`
  after each chunk. A missed heartbeat ends the attempt with
  `:heartbeat_timeout` and uses the ordinary retry policy. This option is
  disabled by default.

  Implementing the optional `c:idempotency_key/1` callback stores the key in
  the durable task payload. Once an activity result has been committed,
  another task for the same activity module and key reuses that committed
  result without running the activity body again. This suppresses duplicate
  execution after Continuum has recorded success; external systems should
  still receive the same key because a worker can crash after the side effect
  succeeds but before Continuum commits the result.
  """

  @type retry_policy :: keyword()
  @type duration :: {:seconds | :minutes | :hours, pos_integer()}

  @callback run(any()) :: {:ok, term()} | {:error, term()}
  @callback run(Continuum.Activity.Context.t(), any()) :: {:ok, term()} | {:error, term()}
  @doc """
  Returns a stable idempotency key for a scheduled activity call, or `nil`.

  Keys are scoped by activity module, not by run. Any run invoking the same
  activity module with the same key receives the same committed result.
  """
  @callback idempotency_key(any()) :: binary() | nil

  @optional_callbacks [run: 1, run: 2, idempotency_key: 1]

  defmacro __using__(opts) do
    retry = Keyword.get(opts, :retry, max_attempts: 1)
    timeout = Keyword.get(opts, :timeout, {:seconds, 30})
    context? = Keyword.get(opts, :context, false)
    queue = normalize_queue!(Keyword.get(opts, :queue, "default"))
    priority = normalize_priority!(Keyword.get(opts, :priority, 0))

    unless is_boolean(context?) do
      raise ArgumentError, "Continuum.Activity :context must be a boolean"
    end

    policy =
      Continuum.Activity.Policy.normalize!(
        retry: retry,
        timeout: timeout,
        context: context?,
        heartbeat_timeout: Keyword.get(opts, :heartbeat_timeout)
      )

    quote do
      @behaviour Continuum.Activity

      @continuum_activity_retry unquote(retry)
      @continuum_activity_timeout unquote(timeout)
      @continuum_activity_policy unquote(Macro.escape(policy))
      @continuum_activity_context unquote(context?)
      @continuum_activity_queue unquote(queue)
      @continuum_activity_priority unquote(priority)

      def __continuum_activity__ do
        %{
          module: __MODULE__,
          retry: @continuum_activity_retry,
          timeout: @continuum_activity_timeout,
          policy: @continuum_activity_policy,
          context?: @continuum_activity_context,
          queue: @continuum_activity_queue,
          priority: @continuum_activity_priority
        }
      end
    end
  end

  defp normalize_queue!(queue) when is_atom(queue),
    do: queue |> Atom.to_string() |> normalize_queue!()

  defp normalize_queue!(queue)
       when is_binary(queue) and byte_size(queue) > 0 and byte_size(queue) <= 128,
       do: queue

  defp normalize_queue!(queue) do
    raise ArgumentError,
          "Continuum.Activity :queue must be a non-empty atom/string of at most 128 bytes, got: #{inspect(queue)}"
  end

  defp normalize_priority!(priority) when is_integer(priority), do: priority

  defp normalize_priority!(priority) do
    raise ArgumentError,
          "Continuum.Activity :priority must be an integer, got: #{inspect(priority)}"
  end
end
