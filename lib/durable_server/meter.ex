defmodule DurableServer.Meter do
  @moduledoc """
  A behaviour that measures a node's CPU and memory use.

  The supervisor checks these readings against `:max_cpu` and `:max_memory` and publishes them
  in its heartbeat for placement. The default, `DurableServer.Meter.System`, reads the operating
  system through `:os_mon`. Pass your own module with the `:meter` option when the operating
  system reports the wrong machine, such as a container with limits smaller than its host:

      {DurableServer.Supervisor,
       name: MyApp.DurableSup,
       prefix: "myapp/",
       max_memory: 85,
       meter: {MyApp.ContainerMeter, []}}

  When a resource limit is set, the lifecycle process calls `c:init/1` once, then `c:measure/1`
  at start and every 60 seconds. `c:measure/1` must not raise, because a crash there restarts
  the supervisor. Return `0.0` for a reading that is not available.
  """

  @typedoc "Percentages. `:cpu` may exceed 100 when the node has more work than CPU."
  @type usage :: %{cpu: number(), memory: number()}

  @doc "Returns the state for the first `c:measure/1` call."
  @callback init(opts :: keyword()) :: state :: term()

  @doc "Returns the current readings and the state for the next call."
  @callback measure(state :: term()) :: {usage(), state :: term()}
end
