defmodule DurableServer.MeterTest do
  use ExUnit.Case, async: false
  import DurableServer.TestHelper

  alias DurableServer.LifecycleManager

  defmodule FixedMeter do
    @behaviour DurableServer.Meter

    @impl true
    def init(opts), do: {Keyword.fetch!(opts, :test), Keyword.fetch!(opts, :usage)}

    @impl true
    def measure({test, usage} = state) do
      send(test, :measured)
      {usage, state}
    end
  end

  defmodule MeterTestServer do
    use DurableServer, vsn: 1

    @impl true
    def init(state, _info), do: {:ok, state}

    @impl true
    def dump_state(state), do: state

    @impl true
    def load_state(_vsn, state), do: state
  end

  setup do
    supervisor_name = :"meter_sup_#{:erlang.unique_integer([:positive])}"
    prefix = "meter_test_#{:erlang.unique_integer([:positive])}/"
    {:ok, supervisor_name: supervisor_name, prefix: prefix}
  end

  defp start(supervisor_name, prefix, usage, limits) do
    start_supervised!(
      {DurableServer.Supervisor,
       [
         name: supervisor_name,
         prefix: prefix,
         object_store: test_object_store_opts(),
         meter: {FixedMeter, test: self(), usage: usage}
       ] ++ limits}
    )
  end

  test "accepts a child when the meter reports usage under the limits", ctx do
    start(ctx.supervisor_name, ctx.prefix, %{cpu: 10.0, memory: 40.0},
      max_cpu: 80,
      max_memory: 85
    )

    assert_received :measured
    assert :ok = LifecycleManager.check_capacity(ctx.supervisor_name, MeterTestServer)

    assert {:ok, _} =
             DurableServer.Supervisor.start_child(
               ctx.supervisor_name,
               {MeterTestServer, key: "under", initial_state: %{}},
               max_placement_retries: 0
             )
  end

  test "refuses a child when the meter reports memory at the limit", ctx do
    start(ctx.supervisor_name, ctx.prefix, %{cpu: 10.0, memory: 90.0}, max_memory: 85)

    assert {:error, {:limit_reached, :max_memory, %{current: 90.0, limit: 85}}} =
             LifecycleManager.check_capacity(ctx.supervisor_name, MeterTestServer)

    assert {:error, {:capacity_limit, :no_available_nodes}} =
             DurableServer.Supervisor.start_child(
               ctx.supervisor_name,
               {MeterTestServer, key: "over", initial_state: %{}},
               placement_timeout: 0
             )
  end

  test "refuses a child when the meter reports CPU at the limit", ctx do
    start(ctx.supervisor_name, ctx.prefix, %{cpu: 95.0, memory: 10.0}, max_cpu: 90)

    assert {:error, {:limit_reached, :max_cpu, %{current: 95.0, limit: 90}}} =
             LifecycleManager.check_capacity(ctx.supervisor_name, MeterTestServer)
  end

  test "does not measure when no resource limit is set", ctx do
    start(ctx.supervisor_name, ctx.prefix, %{cpu: 99.0, memory: 99.0}, [])

    refute_received :measured
    assert :ok = LifecycleManager.check_capacity(ctx.supervisor_name, MeterTestServer)
  end
end
