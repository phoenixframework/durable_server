defmodule DurableServer.CreateChildTest do
  use ExUnit.Case, async: false
  import DurableServer.TestHelper

  alias DurableServer.{LifecycleManager, StorageBackend, TestCounterServer}

  @moduletag :capture_log

  defmodule Counter do
    use DurableServer, vsn: 3

    def dump_state(state), do: Map.take(state, [:count])
    def load_state(old_vsn, %{"count" => count}), do: %{count: count, old_vsn: old_vsn}

    def init(state, info) do
      send(info.test, {:init, info.key, self(), state})
      {:ok, state, info.init_opts}
    end
  end

  defmodule Switch do
    use DurableServer, vsn: 1, behaviour: :gen_statem

    def callback_mode, do: :handle_event_function
    def dump_state({state, count}), do: %{"state" => Atom.to_string(state), "count" => count}
    def load_state(_old_vsn, %{"state" => "off", "count" => count}), do: {:off, count}

    def init(state_and_count, info) do
      send(info.test, {:init, info.key, self(), state_and_count})
      {state, count} = state_and_count
      {:ok, state, count}
    end
  end

  defp start_supervisor(opts \\ []) do
    id = System.unique_integer([:positive])

    opts =
      Keyword.merge(
        [
          name: :"create_child_#{id}",
          prefix: "create_child_#{System.system_time(:microsecond)}_#{id}/",
          object_store: test_object_store_opts(),
          initial_discovery_delay_ms: 60_000,
          discovery_interval_ms: 60_000,
          graceful_shutdown_timeout_ms: 500,
          init_info: %{test: self(), init_opts: [permanent: true]}
        ],
        opts
      )

    start_supervised!({DurableServer.Supervisor, opts})
    opts
  end

  defp counter(key, count \\ 1),
    do: {Counter, key: key, initial_state: %{count: count, not_dumped: true}}

  defp create(supervisor, child), do: DurableServer.Supervisor.create_child(supervisor, child)
  defp info(supervisor, key), do: DurableServer.Supervisor.get_server_info(supervisor, key)
  defp discover(supervisor), do: send(LifecycleManager.name(supervisor), :discover_and_restart)

  test "stores the dumped state and starts nothing" do
    supervisor = start_supervisor()[:name]

    assert create(supervisor, counter("a")) == :ok

    assert {:ok, info} = info(supervisor, "a")
    assert %{module: Counter, vsn: 3, status: :stopped_graceful, permanent: true} = info
    assert info.user_state == %{"count" => 1}
    refute info.running
    refute_received {:init, "a", _pid, _state}
  end

  test "discovery starts the child from the stored state" do
    supervisor = start_supervisor()[:name]
    assert create(supervisor, counter("a", 7)) == :ok

    discover(supervisor)

    assert_receive {:init, "a", _pid, %{count: 7, old_vsn: 3}}, 5_000
  end

  test "discovery starts a state machine" do
    supervisor = start_supervisor()[:name]
    assert create(supervisor, {Switch, key: "s", initial_state: {:off, 2}}) == :ok

    discover(supervisor)

    assert_receive {:init, "s", _pid, {:off, 2}}, 5_000
  end

  for fun <- [:start_child, :ensure_started_child] do
    test "#{fun} starts the child at once from the stored state" do
      supervisor = start_supervisor()[:name]
      assert create(supervisor, counter("a", 7)) == :ok

      assert {:ok, {pid, _meta}} =
               apply(DurableServer.Supervisor, unquote(fun), [supervisor, counter("a", 0)])

      assert_received {:init, "a", ^pid, %{count: 7}}
    end
  end

  test "the permanent option of init replaces the stored one" do
    supervisor = start_supervisor(init_info: %{test: self(), init_opts: []})[:name]
    assert create(supervisor, counter("a")) == :ok

    assert {:ok, _} = DurableServer.Supervisor.ensure_started_child(supervisor, counter("a"))

    assert {:ok, %{running: true, permanent: false}} = info(supervisor, "a")
  end

  test "another node starts a child that its creator cannot run" do
    unless Node.alive?() do
      {:ok, _} = Node.start(:"create_child_#{System.unique_integer([:positive])}", :shortnames)
    end

    {:ok, peer, remote} =
      :peer.start(%{name: :"create_child_peer_#{System.unique_integer([:positive])}"})

    on_exit(fn ->
      System.delete_env("CREATE_CHILD_HOST")
      if Process.alive?(peer), do: :peer.stop(peer)
    end)

    :ok = :erpc.call(remote, :code, :add_paths, [:code.get_path()])
    {:ok, _} = :erpc.call(remote, Application, :ensure_all_started, [:durable_server])
    System.put_env("CREATE_CHILD_HOST", "creator")
    :ok = :erpc.call(remote, System, :put_env, ["CREATE_CHILD_HOST", "other"])

    opts =
      start_supervisor(
        max_children: %{TestCounterServer => 0},
        sticky_placement: %{TestCounterServer => [CREATE_CHILD_HOST: 0]},
        init_info: %{}
      )

    {:ok, _} =
      :erpc.call(remote, Supervisor, :start_child, [
        DurableServer.AppSupervisor,
        {DurableServer.Supervisor, Keyword.delete(opts, :max_children)}
      ])

    supervisor = opts[:name]
    child = {TestCounterServer, key: "a", initial_state: %{count: 7}}
    assert create(supervisor, child) == :ok

    :erpc.call(remote, Kernel, :send, [
      LifecycleManager.name(supervisor),
      :discover_and_restart
    ])

    assert {pid, _meta} = await_lookup(supervisor, "a")
    assert node(pid) == remote
    assert GenServer.call(pid, :get_count) == 7
  end

  defp await_lookup(supervisor, key, attempts \\ 100) do
    case DurableServer.Supervisor.lookup(supervisor, key) do
      nil when attempts > 0 ->
        Process.sleep(50)
        await_lookup(supervisor, key, attempts - 1)

      result ->
        result
    end
  end

  describe "a key that has a stored state" do
    test "only one of several concurrent calls creates the child" do
      supervisor = start_supervisor()[:name]

      results =
        1..10
        |> Task.async_stream(&create(supervisor, counter("a", &1)), max_concurrency: 10)
        |> Enum.map(fn {:ok, result} -> result end)

      assert Enum.frequencies(results) == %{:ok => 1, {:error, :already_exists} => 9}
    end

    test "is already_exists for a running child" do
      supervisor = start_supervisor()[:name]
      {:ok, _} = DurableServer.Supervisor.start_child(supervisor, counter("a", 1))

      assert create(supervisor, counter("a", 2)) == {:error, :already_exists}
      assert {:ok, %{running: true, user_state: %{"count" => 1}}} = info(supervisor, "a")
    end

    for status <- [:stopped_permanent, :permanently_crashed, :cordoned, :deleting] do
      test "is already_exists and unchanged with status #{status}" do
        opts = start_supervisor()
        supervisor = opts[:name]
        %{storage_backend: backend} = DurableServer.Supervisor.__get_config__(supervisor)
        storage_key = opts[:prefix] <> "a"
        assert create(supervisor, counter("a", 1)) == :ok

        {:ok, _} =
          StorageBackend.update_object(backend, storage_key, fn %{body: stored} ->
            {:ok, put_in(stored.meta.status, unquote(status))}
          end)

        {:ok, before} = StorageBackend.get_object(backend, storage_key)

        assert create(supervisor, counter("a", 2)) == {:error, :already_exists}
        assert StorageBackend.get_object(backend, storage_key) == {:ok, before}
      end
    end
  end

  describe "storage writes" do
    defp claim_adapter(respond) do
      test = self()

      fn request ->
        if request.method == :put and Req.Request.get_header(request, "if-none-match") == ["*"] do
          send(test, {:claim, self()})
          respond.(request)
        else
          Req.Steps.run_finch(request)
        end
      end
    end

    defp start_supervisor_with_claims(respond) do
      req_opts = [adapter: claim_adapter(respond), retry_delay: 0, retry_log_level: false]
      start_supervisor(object_store: test_object_store_opts(req_opts: req_opts))[:name]
    end

    test "run in the calling process" do
      supervisor = start_supervisor_with_claims(&Req.Steps.run_finch/1)
      test = self()

      assert create(supervisor, counter("a")) == :ok
      assert_received {:claim, ^test}
    end

    defp lose_responses(count) do
      claims = :counters.new(1, [])

      fn request ->
        :counters.add(claims, 1, 1)
        {request, response} = Req.Steps.run_finch(request)

        if :counters.get(claims, 1) <= count,
          do: {request, %Req.TransportError{reason: :closed}},
          else: {request, response}
      end
    end

    test "are ok when it was stored, its response was lost, and the retry found it" do
      supervisor = start_supervisor_with_claims(lose_responses(1))

      assert create(supervisor, counter("a", 1)) == :ok
      assert create(supervisor, counter("a", 1)) == {:error, :already_exists}
    end

    test "returns the reason when every response was lost, although the child is stored" do
      supervisor = start_supervisor_with_claims(lose_responses(3))

      assert create(supervisor, counter("a")) == {:error, %Req.TransportError{reason: :closed}}
      assert {:ok, %{permanent: true}} = info(supervisor, "a")
      assert create(supervisor, counter("a")) == {:error, :already_exists}
    end
  end

  test "store the child while the local supervisor is draining" do
    supervisor = start_supervisor()[:name]
    :ets.insert(DurableServer.Supervisor.__ets_table_name__(supervisor), {:shutting_down, true})

    assert create(supervisor, counter("a")) == :ok
    assert {:ok, %{permanent: true}} = info(supervisor, "a")
  end
end
