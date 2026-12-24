defmodule Continuum.Test.ClusterFlows do
  @moduledoc false

  defmodule SideEffectFlow do
    @moduledoc false

    use Continuum.Workflow, version: 1

    def run(input) do
      Continuum.side_effect(fn ->
        {:claimed_by, Continuum.Test.ImpureProbe.current_node(), input.value}
      end)

      {:ok, input.value}
    end
  end

  defmodule SignalFlow do
    @moduledoc false

    use Continuum.Workflow, version: 1

    def run(_input) do
      await(signal(:continue))
    end
  end

  defmodule Activity do
    @moduledoc false

    use Continuum.Activity, retry: [max_attempts: 2]

    def run(input) do
      if String.contains?(Atom.to_string(node()), "activity_a") do
        Process.sleep(:infinity)
      else
        {:ok, input.value * 2}
      end
    end
  end

  defmodule ActivityFlow do
    @moduledoc false

    use Continuum.Workflow, version: 1

    def run(input) do
      activity(Activity.run(input), retry: [max_attempts: 2])
    end
  end

  defmodule SlowCall do
    @moduledoc false

    use Continuum.Activity, retry: [max_attempts: 2]

    def run(origin) do
      send({__MODULE__, origin}, {:call_started, self()})

      receive do
        {:finish, result} -> {:ok, result}
      end
    end
  end

  defmodule ApprovalFlow do
    @moduledoc false

    use Continuum.Workflow, version: 1

    def run(origin) do
      {:ok, result} = activity(SlowCall.run(origin))
      decision = await(signal(:approval))
      {decision, result}
    end
  end
end
