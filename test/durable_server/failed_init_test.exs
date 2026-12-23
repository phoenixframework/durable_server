defmodule DurableServer.FailedInitTest do
  use ExUnit.Case, async: true
  import DurableServer.TestHelper

  alias DurableServer.LifecycleManager

  @moduletag :capture_log

  defmodule Server do
    use DurableServer, vsn: 1

    def dump_state(state), do: state
    def load_state(_old_vsn, state), do: state

    def init(state, info) do
      send(info.test, {:init, self()})

      case Agent.get_and_update(info.inits, &List.pop_at(&1, 0, :permanent)) do
        :raise -> raise "init failed"
        :exit -> exit(:init_failed)
        :ignore -> :ignore
        :hang -> receive(do: (:never_sent -> :ok))
        :permanent -> {:ok, state, permanent: true}
        :temporary -> {:ok, state}
      end
    end
  end

  defmodule Machine do
    use DurableServer, vsn: 1, behaviour: :gen_statem

    def callback_mode, do: :handle_event_function
    def dump_state({:on, data}), do: data
    def load_state(_old_vsn, data), do: {:on, data}

    def init({:on, data}, info) do
      send(info.test, {:init, self()})

      case Agent.get_and_update(info.inits, &List.pop_at(&1, 0, :permanent)) do
        :raise -> raise "init failed"
        :stop -> {:stop, :init_failed}
        :permanent -> {:ok, :on, data, [{:durable, permanent: true}]}
      end
    end
  end

  setup context do
    id = System.unique_integer([:positive])
    inits = start_supervised!({Agent, fn -> [] end})
    supervisor = :"failed_init_#{id}"

    start_supervised!(
      {DurableServer.Supervisor,
       [
         name: supervisor,
         prefix: "failed_init_#{System.system_time(:microsecond)}_#{id}/",
         object_store: test_object_store_opts(),
         initial_discovery_delay_ms: 60_000,
         discovery_interval_ms: 60_000,
         init_info: %{test: self(), inits: inits}
       ] ++ Map.get(context, :supervisor_opts, [])}
    )

    %{supervisor: supervisor, inits: inits}
  end

  defp plan(inits, results), do: Agent.update(inits, fn _ -> results end)
  defp discover(supervisor), do: send(LifecycleManager.name(supervisor), :discover_and_restart)
  defp info(supervisor), do: DurableServer.Supervisor.get_server_info(supervisor, "a")

  defp child(Server), do: {Server, key: "a", initial_state: %{}}
  defp child(Machine), do: {Machine, key: "a", initial_state: {:on, %{}}}

  defp await_down(pid) do
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 5_000
  end

  defp start_and_kill(supervisor, module) do
    {:ok, {pid, _meta}} = DurableServer.Supervisor.start_child(supervisor, child(module))
    assert_received {:init, ^pid}
    Process.exit(pid, :kill)
    await_down(pid)
  end

  defp discover_failed_start(supervisor) do
    discover(supervisor)
    assert_receive {:init, pid}, 5_000
    await_down(pid)
  end

  defp discover_start(supervisor) do
    discover(supervisor)
    assert_receive {:init, pid}, 5_000
    :sys.get_state(pid)
    assert {:ok, %{running: true, permanent: true}} = info(supervisor)
  end

  for {module, failure} <- [
        {Server, :raise},
        {Server, :exit},
        {Machine, :raise},
        {Machine, :stop}
      ] do
    test "discovery retries a permanent #{inspect(module)} whose init ends with #{failure}",
         %{supervisor: supervisor, inits: inits} do
      start_and_kill(supervisor, unquote(module))
      plan(inits, [unquote(failure), unquote(failure)])

      discover_failed_start(supervisor)
      discover_failed_start(supervisor)
      discover_start(supervisor)
    end
  end

  test "discovery retries a permanent child whose process is killed during init",
       %{supervisor: supervisor, inits: inits} do
    start_and_kill(supervisor, Server)
    plan(inits, [:hang])

    discover(supervisor)
    assert_receive {:init, pid}, 5_000
    Process.exit(pid, :kill)
    await_down(pid)

    assert {:ok, %{running: false, permanent: true}} = info(supervisor)
    discover_start(supervisor)
  end

  @tag supervisor_opts: [module_circuit_breaker_count: 2]
  test "the module circuit breaker stops the retries of an init that always fails",
       %{supervisor: supervisor, inits: inits} do
    start_and_kill(supervisor, Server)
    plan(inits, List.duplicate(:raise, 10))

    discover_failed_start(supervisor)
    discover_failed_start(supervisor)

    discover(supervisor)
    refute_receive {:init, _pid}, 500
  end

  test "discovery does not start a permanent child again after init returns :ignore",
       %{supervisor: supervisor, inits: inits} do
    start_and_kill(supervisor, Server)
    plan(inits, [:ignore])

    discover_failed_start(supervisor)

    assert {:ok, %{permanent: false, status: :stopped_graceful}} = info(supervisor)
    discover(supervisor)
    refute_receive {:init, _pid}, 500
  end

  test "a child that was not permanent stays down after a failed init",
       %{supervisor: supervisor, inits: inits} do
    plan(inits, [:temporary, :raise])
    start_and_kill(supervisor, Server)

    {:error, _} = DurableServer.Supervisor.start_child(supervisor, child(Server), timeout: 2_000)
    assert_received {:init, _pid}

    assert {:ok, %{permanent: false}} = info(supervisor)
    discover(supervisor)
    refute_receive {:init, _pid}, 500
  end
end
