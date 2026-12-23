defmodule DurableServer.Supervisor do
  @moduledoc """
  Supervisor for DurableServer processes with lifecycle management and graceful shutdown.

  DurableServer.Supervisor provides a scoped environment for managing DurableServer
  processes similar to how Task.Supervisor manages Task processes. Each supervisor
  instance maintains its own lifecycle manager, heartbeat system, and object storage
  namespace, preventing conflicts between different applications or components.

  ## Usage

  Start a DurableServer.Supervisor in your application supervision tree:

      children = [
        {DurableServer.Supervisor, name: MyApp.DurableSup, prefix: "myapp/"}
      ]

  Then start DurableServer processes through the supervisor:

      DurableServer.Supervisor.start_child(
        MyApp.DurableSup,
        {MyServer, key: "user_123", initial_state: %{}}
      )

  ## Architecture

  Each DurableServer.Supervisor creates the following supervision tree:

      MyApp.DurableSup
      ├── TaskSupervisor          # The task supervisor for for async internal operations
      ├── DynamicSupervisor       # The supervisor for all `DurableServer` processes on this node
      ├── SingleflightGuard       # Guard table sweeper for ensure_started waiters
      ├── LifecycleManager        # Monitors and restarts crashed servers
      └── Terminator              # Coordinates graceful shutdown

  ### Components

  **LifecycleManager**: Automatically detects and restarts crashed or orphaned
  DurableServer processes within this supervisor's scope. Uses object storage
  queries and node heartbeats to identify servers that need restart.

  **SingleflightGuard**: Maintains and sweeps the per-key/module waiter guard
  table used by `ensure_started_child/3` overload protection.

  **Terminator**: Handles graceful shutdown by instructing all DurableServer
  processes to sync their state before termination. Waits for confirmation
  (up to a timeout) before allowing the supervisor to shut down.

  ### Object Storage Scoping

  Each supervisor uses a unique prefix for object storage to prevent naming
  conflicts:

      prefix: "myapp/"
      # Results in keys like: myapp/user_123, myapp/session_456

  ### Node Heartbeats

  The LifecycleManager maintains node-level heartbeats in object storage at
  `{prefix}__nodes/{node_name}` and caches them locally for efficient health
  checking during restart decisions.

  ## Configuration Options

  - `:name` - Required. Registered name for this supervisor instance
  - `:prefix` - Required. Object storage prefix for scoping (should end with "/")
  - `:max_children` - Maximum concurrent DurableServer processes (default: :infinity)
  - `:hibernate_after` - Milliseconds without a message after which a
    DurableServer process hibernates, compacting its heap to live data. Either a
    positive integer for every module, or a map of `Module => ms`, like
    `:max_children`, where a `:default` key covers modules not listed. Applies
    wherever this supervisor starts a child, including restarts and rehoming.
    Default: `nil` (never hibernate).
  - `:discovery_interval_ms` - How often to scan for orphaned servers (default: 60_000)
  - `:initial_discovery_delay_ms` - Initial delay before the first discovery sweep.
    Accepts either a fixed integer delay or a `{min_ms, max_ms}` jitter tuple
    (default: `{1_000, 6_000}`)
  - `:discovery_burst_count` - Number of initial discovery sweeps to run back-to-back
    without waiting for the discovery interval (default: 3)
  - `:discovery_shuffle_batch_size` - Number of candidate keys to accumulate before
    shuffling restart order (default: 20_000)
  - `:parallel_restart_batch_size` - Number of restart attempts to run concurrently per
    node during a discovery sweep (default: 50)
  - `:restart_start_timeout_ms` - Maximum time to wait for a claimed LM restart to
    finish bootstrapping before treating the outcome as unknown (default: 30_000)
  - `:restart_claim_preferred_fanout` - Number of eligible nodes allowed to contend for
    a freshly restartable key before widening (default: 2)
  - `:restart_claim_expanded_fanout` - Number of eligible nodes allowed to contend after
    the first restart-gate age threshold (default: 4)
  - `:restart_claim_gate_expand_after_ms` - Age after which restart contention widens
    from preferred to expanded fanout (default: 30_000)
  - `:restart_claim_gate_disable_after_ms` - Age after which the restart contention gate
    is disabled and all eligible nodes may contend (default: 120_000)
  - `:heartbeat_interval_ms` - How often to write node heartbeats (default: 10_000)
  - `:heartbeat_staleness_threshold_ms` - How long a node heartbeat may go without success
    before the node is considered stale/orphan-claimable (default: 30_000)
  - `:heartbeat_future_skew_tolerance_ms` - Maximum accepted clock lead in a persisted
    cross-node heartbeat (default: 5_000)
  - `:delete_tombstone_delete_request_margin_ms` - Safety margin added to
    `:heartbeat_staleness_threshold_ms` before an abandoned delete tombstone may be
    replaced by an explicit start. Existing delete tombstones are only reused for
    physical delete while they are outside this margin. Configure this at least as
    high as the storage backend's maximum delete request duration (default: 30_000)
  - `:heartbeat_tracking_mode` - Heartbeat cache strategy: `:poll` or `:subscribe`.
    Defaults from backend capabilities.
  - `:heartbeat_reconcile_interval_ms` - Full heartbeat cache reconcile interval used
    in `:subscribe` mode (default from backend capabilities).
  - `:graceful_shutdown_timeout_ms` - Maximum time each child gets to persist and stop
    once its shutdown begins (default: 30_000).
  - `:graceful_shutdown_total_timeout_ms` - Maximum time for the complete coordinated
    shutdown, including discovery and all child batches (default: 55_000).
  - `:dead_node_threshold_ms` - How long before a node is considered permanently dead and cleaned up
    (default: 86_400_000 = 24 hours)
  - `:crash_threshold_count` - Number of crashes before marking object as permanently crashed
    (default: 5)
  - `:crash_threshold_window_ms` - Time window for crash threshold counting
    (default: 3_600_000 = 1 hour)
  - `:module_circuit_breaker_count` - Module-wide crash limit before circuit breaker opens
    (default: 50)
  - `:module_circuit_breaker_window_ms` - Time window for module circuit breaker
    (default: 300_000 = 5 minutes)
  - `:module_circuit_breaker_cooldown_ms` - Cooldown period when module circuit breaker opens
    (default: 600_000 = 10 minutes)
  - `:global_lock_failure_count` - Supervisor-wide lock race threshold before the
    global lock circuit breaker opens (default: 100)
  - `:global_lock_failure_window_ms` - Time window for the global lock circuit breaker
    threshold (default: 30_000 = 30 seconds)
  - `:global_lock_failure_cooldown_ms` - Cooldown period when the global lock circuit
    breaker opens (default: 60_000 = 1 minute)
  - `:backend` - Optional storage backend spec:
    `{BackendModule, opts}` or a pre-initialized `%DurableServer.StorageBackend{}`
  - `:object_store` - Legacy object storage config (used when `:backend` is not set)
  - `:max_cpu` - Maximum CPU usage percentage before rejecting new children on this node.
    Values above 100 are valid since CPU load can exceed 100% when the run queue is larger than the core count.
    When CPU usage reaches this threshold, new placements will be routed to other nodes.
  - `:max_memory` - Maximum memory usage percentage (1-100) before rejecting new children on this node.
    When memory usage reaches this threshold, new placements will be routed to other nodes.
  - `:max_disk` - Maximum disk usage as `{percent, mount_point}` tuple (e.g., `{90, "/data"}`).
    When disk usage on the specified mount point reaches the threshold, new placements will be
    routed to other nodes. Unlike CPU and memory limits, disk limits are bypassed for sticky
    restarts (children returning to their previous node) since part of the disk usage is the
    child's own data.
  - `:heartbeat_meta` - Optional node metadata as a map or zero-arity function returning a map.
    Metadata is included in heartbeats and can be queried via `get_cluster_nodes/1` for admin
    dashboards or other informational purposes. Keys are converted to strings during JSON
    serialization. Example: `heartbeat_meta: %{"app" => "myapp"}`
    or `heartbeat_meta: fn -> %{"deployment" => "bluegreen"} end`
  - `:placement_region` - Optional region label used for placement timeout tuning.
    This value is written to heartbeat metadata as `"placement_region"` and used to detect
    same-region vs cross-region placement calls.
  - `:placement_erpc_timeout_same_region_ms` - Timeout for remote placement ERPC calls when
    target node is in the same `placement_region`. Default: `3_000`
  - `:placement_erpc_timeout_cross_region_ms` - Timeout for remote placement ERPC calls when
    target node is in a different/unknown `placement_region`. Default: `8_000`
  - `:max_singleflight_waiters_per_key_module` - Per `{key, module}` cap for
    concurrent `ensure_started_child/3` waiters. Calls beyond the cap fail fast with
    `{:error, :singleflight_overloaded}`. Default: `50_000`. Set to `nil` to disable.
  - `:sticky_placement_history_limit` - Maximum number of placement history entries to keep
    per server (default: 5). History tracks unique placement changes over time, useful for
    identifying displaced servers and re-homing decisions. Oldest entries are pruned first.
  - `:init_info` - A map of user-defined data passed to each DurableServer's `init/2` callback.
    Use this to provide shared configuration, API clients, or other dependencies to all servers
    managed by this supervisor. The map is merged with built-in keys (`:supervisor`,
    `:task_supervisor`, `:dynamic_supervisor`). Example: `init_info: %{api_client: MyApp.API}`
  - `:group` - Options to pass to `Group`
    - `:shards` - The number of group shards. Defaults to 8
    - `:log` - The log level. One of `false`, `:info`, or `:verbose`. Defaults `:info`.

  ## Examples

      # Basic usage
      {DurableServer.Supervisor, name: MyApp.DurableSup, prefix: "myapp/"}

      # With custom intervals
      {DurableServer.Supervisor,
       name: MyApp.DurableSup,
       prefix: "myapp/",
       discovery_interval_ms: 30_000,
       heartbeat_interval_ms: 15_000}

      # With an explicit backend module
      {DurableServer.Supervisor,
       name: MyApp.DurableSup,
       prefix: "myapp/",
       backend:
         {DurableServer.Backends.ObjectStore,
          [
            bucket: "my-bucket",
            region: "iad"
          ]}}

      # With resource limits
      {DurableServer.Supervisor,
       name: MyApp.DurableSup,
       prefix: "myapp/",
       max_cpu: 80,
       max_memory: 85,
       max_disk: {90, "/data"}}

      # With init_info for passing dependencies to servers
      {DurableServer.Supervisor,
       name: MyApp.DurableSup,
       prefix: "myapp/",
       init_info: %{api_client: MyApp.APIClient, pubsub: MyApp.PubSub}}

      # Start a server
      {:ok, {pid, _meta}} = DurableServer.Supervisor.start_child(
        MyApp.DurableSup,
        {MyUserServer, key: "user_123", initial_state: %{name: "Alice"}}
      )

      # Terminate a specific server
      DurableServer.Supervisor.terminate_child(pid)
  """

  use Supervisor
  require Logger

  @durable :durable

  alias DurableServer

  alias DurableServer.{
    LifecycleManager,
    Terminator,
    CircuitBreaker,
    Meta,
    SingleflightGuard,
    StoredState
  }

  alias DurableServer.ObjectStore
  alias DurableServer.StorageBackend

  @max_start_child_tries 10
  @default_ready_timeout 5_000
  @remote_placement_ready_timeout 500
  @shutdown_placement_attempt_wait_timeout :timer.seconds(1)
  @default_placement_timeout :timer.seconds(15)

  # A stored-object read that fails for a reason that may pass (a throttled or
  # failed store response, a timeout, a dropped connection) is tried this many
  # times in all, within the caller's deadline, before the caller is told that
  # storage is unavailable.
  @stored_read_attempts 3
  @stored_read_retry_base_ms 100
  @default_start_child_timeout 5_000
  @already_started_registration_poll_ms 100
  @default_discovery_interval_ms 60_000
  @default_initial_discovery_delay_ms {1_000, 6_000}
  @default_discovery_shuffle_batch_size 20_000
  @default_parallel_restart_batch_size 50
  @default_restart_start_timeout_ms 30_000
  @default_heartbeat_staleness_threshold_ms 30_000
  @default_heartbeat_future_skew_tolerance_ms 5_000
  @default_delete_tombstone_delete_request_margin_ms 30_000
  @default_restart_claim_preferred_fanout 2
  @default_restart_claim_expanded_fanout 4
  @default_restart_claim_gate_expand_after_ms :timer.seconds(30)
  @default_restart_claim_gate_disable_after_ms :timer.minutes(2)
  @default_heartbeat_interval_ms 10_000
  @default_heartbeat_tracking_mode :poll
  @default_heartbeat_reconcile_interval_ms 10_000
  @placement_retry_interval 500
  @placement_candidate_pool_multiplier 4
  @placement_candidate_pool_min 10
  @placement_node_timeout_cooldown_ms :timer.seconds(15)
  @placement_erpc_timeout_same_region_ms 3_000
  @placement_erpc_timeout_cross_region_ms 8_000
  @restart_claim_race_poll_ms 100
  @ensure_started_singleflight_wait_timeout_ms :timer.seconds(30)
  @default_max_singleflight_waiters_per_key_module 50_000
  @ekv_backend_option_keys [
    :name,
    :consistent_reads,
    :cas_retries,
    :backoff,
    :timeout,
    :task_supervisor,
    :ekv_mod,
    :ekv_supervisor_mod
  ]
  @ekv_backend_non_name_option_keys [
    :consistent_reads,
    :cas_retries,
    :backoff,
    :timeout,
    :task_supervisor,
    :ekv_mod,
    :ekv_supervisor_mod
  ]
  @ekv_control_option_keys [:start]

  @doc """
  Checks if the DurableServer.Supervisor is ready to handle requests.

  Returns `true` once the supervisor and its lifecycle manager child are
  registered, `false` otherwise.

  This is safe to call at any time, even if the supervisor hasn't started yet.
  """
  def ready?(supervisor_name) when is_atom(supervisor_name) do
    Process.whereis(supervisor_name) != nil and
      Process.whereis(LifecycleManager.name(supervisor_name)) != nil
  end

  @doc """
  Blocks until the supervisor is ready or timeout expires.

  Returns `:ok` if ready, `{:error, :timeout}` if timeout expires.

  This is intended to be called via RPC on a node that may still be booting.
  The remote node will block until its supervisor is ready, preventing
  ETS errors from concurrent access during startup.

  ## Options

  - `:timeout` - Maximum time to wait in milliseconds (default: #{@default_ready_timeout})
  - `:poll_interval` - How often to check readiness in milliseconds (default: 100)
  """
  def wait_until_ready(supervisor_name, opts \\ []) when is_atom(supervisor_name) do
    timeout = Keyword.get(opts, :timeout, @default_ready_timeout)
    poll_interval = Keyword.get(opts, :poll_interval, 100)
    deadline = System.monotonic_time(:millisecond) + timeout

    do_wait_until_ready(supervisor_name, deadline, poll_interval)
  end

  defp do_wait_until_ready(supervisor_name, deadline, poll_interval) do
    if ready?(supervisor_name) do
      :ok
    else
      remaining = deadline - System.monotonic_time(:millisecond)

      if remaining <= 0 do
        {:error, :timeout}
      else
        Process.sleep(min(poll_interval, remaining))
        do_wait_until_ready(supervisor_name, deadline, poll_interval)
      end
    end
  end

  @doc """
  Looks up a global durable server by key.

  *Note*: the provided key is *not* prefixed – the configured supervisor prefix
  will automatically be applied when looking up the key from underlying storage.

  ## Examples

      {DurableServer.Supervisor, name: MyDurableSup, prefix: "myapp/"}
      {:ok, {pid, _meta}} = DurableServer.Supervisor.start_child(
        MyDurableSup,
        {Counter, key: "counter123", initial_state: %{value: 0}}
      )

      iex> {pid, _meta} = DurableServer.Supervisor.lookup(MyDurableUp, "counter123")
  """
  def lookup(sup_name, key) when is_atom(sup_name) and is_binary(key) do
    case Group.lookup(sup_name, key, extract_meta: & &1) do
      {pid, meta} when is_pid(pid) ->
        owner_node = node(pid)

        cond do
          # handle case where node-local DOWN from a caller races group cleanup
          owner_node == Node.self() and not Process.alive?(pid) ->
            nil

          # if Group still points at a disconnected node, treat as not found so callers
          # can re-resolve placement instead of repeatedly targeting stale owners.
          owner_node != Node.self() and owner_node not in Node.list(:connected) ->
            report_placement_diagnostic(sup_name, :lookup_remote_node_disconnected)

            nil

          true ->
            {pid, meta.user_meta}
        end

      nil ->
        nil
    end
  end

  @doc """
  Gets all cluster nodes from the heartbeat cache with their heartbeat metadata.

  Returns a map of node names to node info maps containing heartbeat_meta.

  ## Examples

      iex> get_cluster_nodes(MyApp.DurableSupervisor)
      %{
        "node1@host" => %{heartbeat_meta: %{"region" => "ord"}},
        "node2@host" => %{heartbeat_meta: nil}
      }

  """
  def get_cluster_nodes(supervisor_name) when is_atom(supervisor_name) do
    LifecycleManager.get_cluster_nodes(supervisor_name)
  end

  @doc """
  Gets detailed information about a server from storage.

  Returns a rich map with server information regardless of whether the server
  is currently running. This is useful for admin dashboards, debugging, and
  re-homing decisions.

  ## Return Value

  Returns `{:ok, info_map}` on success or `{:error, :not_found}` if the server
  doesn't exist in storage.

  The info map contains:

    * `:key` - The server's unique key
    * `:module` - The DurableServer module
    * `:vsn` - The state version
    * `:status` - Server status (`:running`, `:stopped_graceful`, `:crashed`, etc.)
    * `:permanent` - Whether the server is marked as permanent
    * `:last_heartbeat_at` - Timestamp of last heartbeat (milliseconds)
    * `:node` - The node where the server last ran (from storage)
    * `:sticky_placement` - Current placement values (where it last ran)
    * `:sticky_placement_history` - History of placement changes (most recent first)
    * `:crash_history` - List of crash entries (most recent first), each with `:timestamp` and `:reason`
    * `:user_state` - The raw user state (JSON decoded from storage)
    * `:pid` - PID if currently running, `nil` otherwise
    * `:running` - Boolean indicating if server is currently running

  ## Placement History

  The `sticky_placement_history` tracks placement changes over time. Each entry
  contains an `:at` timestamp and `:placement` values. Only unique placements are
  recorded (no duplicates when placement doesn't change). The history is capped
  at a configurable limit (default 5), with oldest entries pruned first.

  The first entry is the most recent placement, and the last entry is the oldest
  known placement (which may be the original if history hasn't been pruned):

      info = DurableServer.Supervisor.get_server_info(MySup, "user_123")
      case info.sticky_placement_history do
        [current | _rest] ->
          # current.placement is where it's running now
          # current.at is when it moved there
        [] ->
          # No placement history (no sticky config or new server)
      end

  ## Examples

      iex> DurableServer.Supervisor.get_server_info(MyDurableSup, "user_123")
      {:ok, %{
        key: "user_123",
        module: MyServer,
        vsn: 1,
        status: :running,
        permanent: true,
        last_heartbeat_at: 1704067200000,
        node: "node1@host",
        sticky_placement: [%{env_var: "FLY_REGION", value: "sjc"}],
        sticky_placement_history: [
          %{at: 1704067200000, placement: [%{env_var: "FLY_REGION", value: "sjc"}]},
          %{at: 1704000000000, placement: [%{env_var: "FLY_REGION", value: "ord"}]}
        ],
        user_state: %{"count" => 42},
        pid: #PID<0.123.0>,
        running: true
      }}

      iex> DurableServer.Supervisor.get_server_info(MyDurableSup, "nonexistent")
      {:error, :not_found}

  `{:error, :not_found}` means the store says no state exists. When the state
  could not be read, after retrying a read error that may pass
  (#{@stored_read_attempts} attempts in all), it returns
  `{:error, {:storage_unavailable, reason}}`, which says nothing about whether
  the server exists.

  ## Options

  - `:consistent` - Read from the store's consistent view. With `false`,
    the read is eventually consistent: cheaper, but it can miss state written
    moments ago, so a caller that acts on a miss shouldn't use it. Default:
    `true`.
  """
  def get_server_info(sup_name, key, opts \\ []) when is_atom(sup_name) and is_binary(key) do
    opts = Keyword.validate!(opts, consistent: true)
    %{storage_backend: storage_backend, prefix: prefix} = __get_config__(sup_name)

    fetch = fn ->
      DurableServer.fetch_stored_state(
        storage_backend,
        %{key: key, prefix: prefix},
        consistent: Keyword.fetch!(opts, :consistent)
      )
    end

    case retry_read(fetch, nil) do
      {:ok, %DurableServer.StoredState{meta: meta, state: user_state, vsn: vsn}} ->
        # Check if server is currently running
        {pid, running} =
          case lookup(sup_name, key) do
            {pid, _user_meta} -> {pid, true}
            nil -> {nil, false}
          end

        info = %{
          key: key,
          module: meta.module,
          vsn: vsn,
          status: meta.status,
          permanent: meta.permanent,
          last_heartbeat_at: meta.last_heartbeat_at,
          node: meta.node_str,
          sticky_placement: meta.sticky_placement,
          sticky_placement_history: meta.sticky_placement_history,
          crash_history: meta.crash_history,
          user_state: user_state,
          pid: pid,
          running: running
        }

        {:ok, info}

      {:error, :not_found} ->
        {:error, :not_found}

      {:error, reason} ->
        {:error, {:storage_unavailable, reason}}
    end
  end

  @doc """
  Streams server info for all servers in storage.

  Returns a Stream that yields info maps for each server found in storage.
  Failed fetches are filtered out. Excludes internal node metadata objects.

  This is useful for admin dashboards that need to iterate over all servers
  without loading everything into memory at once.

  ## Examples

      # Stream all servers
      DurableServer.Supervisor.stream_all_server_info(MySup)
      |> Enum.to_list()

      # Stream only permanently crashed servers
      DurableServer.Supervisor.stream_all_server_info(MySup)
      |> Stream.filter(fn info -> info.status == :permanently_crashed end)
      |> Enum.to_list()

  """
  def stream_all_server_info(sup_name) when is_atom(sup_name) do
    %{storage_backend: storage_backend, prefix: prefix} = __get_config__(sup_name)

    storage_backend
    |> StorageBackend.list_all_objects_stream(prefix, error_handler: fn _reason -> :halt end)
    |> Stream.reject(fn %{key: key} -> String.contains?(key, "/__nodes/") end)
    |> Stream.map(fn %{key: storage_key} ->
      key = String.trim_leading(storage_key, prefix)
      # The listing is eventually consistent already; a consistent read per
      # entry would only add load.
      get_server_info(sup_name, key, consistent: false)
    end)
    |> Stream.filter(fn
      {:ok, _info} -> true
      _ -> false
    end)
    |> Stream.map(fn {:ok, info} -> info end)
  end

  @doc """
  Gets the unique node reference for this supervisor instance.

  *Note*: other nodes will rpc us and call this function, which can race our
  table creation and config insert, so we handle those cases explicitly.

  The node_ref is used to detect when a node has been restarted to avoid
  PID reuse from making stale locks appear valid. Each supervisor maintains
  its own node_ref in ets storage that gets cleaned up when supervisor dies.
  """
  def node_ref(supervisor_name) when is_atom(supervisor_name) do
    table_name = ets_table_name(supervisor_name)

    case :ets.lookup(table_name, :node_ref) do
      [{:node_ref, node_ref}] ->
        node_ref

      # possibly still initializing
      [] ->
        Logger.warning(
          "no ets table entry for node_ref `#{inspect(table_name)}` found for #{inspect(supervisor_name)}"
        )

        nil
    end
  rescue
    _ ->
      # possibly still initializing
      Logger.warning(
        "no ets table `#{inspect(ets_table_name(supervisor_name))}` found for #{inspect(supervisor_name)}"
      )

      nil
  end

  @doc """
  Returns the current capacity map for this supervisor.

  Returns a map with `:total` (total children across all modules) and per-module capacity information,
  or `nil` if no limits are configured.

  ## Examples

      iex> current_capacity(MySupervisor)
      %{
        :total => %{current: 50, limit: 100},
        MyModule => %{current: 10, limit: 20}
      }

      iex> current_capacity(UnlimitedSupervisor)
      nil
  """
  def current_capacity(supervisor_name) when is_atom(supervisor_name) do
    %{ets_table: table_name} = __get_config__(supervisor_name)

    limits =
      case :ets.lookup(table_name, :capacity_limits) do
        [{:capacity_limits, limits}] -> limits
        [] -> %{}
      end

    # return nil if no capacity limits configured
    case limits[:max_children] do
      empty when empty in [nil, %{}] ->
        nil

      %{} = max_children ->
        capacity_map = %{}

        # add total capacity if configured
        capacity_map =
          if total_limit = max_children[:total] do
            current = capacity_count(table_name, :capacity_count_total)
            Map.put(capacity_map, :total, %{current: current, limit: total_limit})
          else
            capacity_map
          end

        # add per-module capacity for each configured module
        capacity_map =
          max_children
          |> Enum.reject(fn {k, _v} -> k == :total end)
          |> Enum.reduce(capacity_map, fn {module, limit}, acc ->
            current =
              capacity_count(table_name, {:capacity_count_module, module})

            Map.put(acc, module, %{current: current, limit: limit})
          end)

        if map_size(capacity_map) > 0, do: capacity_map, else: nil
    end
  rescue
    _ -> nil
  end

  defp capacity_count(table_name, key) do
    case :ets.lookup(table_name, key) do
      [{^key, count}] -> count
      [] -> 0
    end
  end

  @doc """
  Starts a DurableServer.Supervisor with the given options.

  ## Options

  - `:name` - Required. The registered name for this supervisor
  - `:prefix` - Required. Object storage prefix (should end with "/")
  - `:max_children` - Maximum concurrent children (default: :infinity)
  - `:hibernate_after` - Milliseconds without a message after which a
    DurableServer process hibernates, compacting its heap to live data. Either a
    positive integer for every module, or a map of `Module => ms`, like
    `:max_children`, where a `:default` key covers modules not listed. Applies
    wherever this supervisor starts a child, including restarts and rehoming.
    Default: `nil` (never hibernate).
  - `:discovery_interval_ms` - Lifecycle discovery interval (default: 60_000)
  - `:initial_discovery_delay_ms` - Initial discovery delay as a fixed integer or
    `{min_ms, max_ms}` jitter tuple (default: `{1_000, 6_000}`)
  - `:discovery_shuffle_batch_size` - Discovery shuffle batch size (default: 20_000)
  - `:parallel_restart_batch_size` - Concurrent restart attempts per node (default: 50)
  - `:restart_start_timeout_ms` - Timeout for LM-owned claimed restarts (default: 30_000)
  - `:restart_claim_preferred_fanout` - Initial restart claim contention fanout (default: 2)
  - `:restart_claim_expanded_fanout` - Expanded restart claim contention fanout (default: 4)
  - `:restart_claim_gate_expand_after_ms` - Age before widening claim fanout (default: 30_000)
  - `:restart_claim_gate_disable_after_ms` - Age before disabling the claim gate (default: 120_000)
  - `:heartbeat_interval_ms` - Node heartbeat interval (default: 10_000)
  - `:heartbeat_staleness_threshold_ms` - Node heartbeat stale/orphan threshold
    (default: 30_000)
  - `:delete_tombstone_delete_request_margin_ms` - Delete tombstone physical-delete
    request safety margin (default: 30_000)
  - `:heartbeat_tracking_mode` - Heartbeat cache strategy: `:poll` or `:subscribe`
  - `:heartbeat_reconcile_interval_ms` - Full heartbeat cache reconcile interval
  - `:graceful_shutdown_timeout_ms` - Per-child graceful shutdown timeout (default: 30_000)
  - `:graceful_shutdown_total_timeout_ms` - Overall graceful shutdown timeout (default: 55_000)
  - `:dead_node_threshold_ms` - Dead node cleanup threshold (default: 300_000)
  - `:crash_threshold_count` - Crashes before permanent crash (default: 5)
  - `:crash_threshold_window_ms` - Crash threshold window (default: 3_600_000)
  - `:module_circuit_breaker_count` - Module crash limit (default: 50)
  - `:module_circuit_breaker_window_ms` - Module circuit breaker window (default: 300_000)
  - `:module_circuit_breaker_cooldown_ms` - Module circuit breaker cooldown (default: 600_000)
  - `:backend` - Optional storage backend spec:
    `{BackendModule, opts}` or a pre-initialized `%DurableServer.StorageBackend{}`
  - `:object_store` - Legacy object storage config (used when `:backend` is not set)
  - `:init_info` - Map of user-defined data passed to each server's `init/2` callback (default: `%{}`)
  - `:placement_region` - Optional region label used for placement timeout tuning.
  - `:placement_erpc_timeout_same_region_ms` - Same-region remote placement ERPC timeout in ms.
    Default: #{@placement_erpc_timeout_same_region_ms}
  - `:placement_erpc_timeout_cross_region_ms` - Cross-region remote placement ERPC timeout in ms.
    Default: #{@placement_erpc_timeout_cross_region_ms}
  - `:max_singleflight_waiters_per_key_module` - Per `{key, module}` cap for
    concurrent `ensure_started_child/3` waiters. Calls beyond the cap fail fast with
    `{:error, :singleflight_overloaded}`. Default: `50_000`. Set to `nil` to disable.
  """
  def start_link(opts) do
    name = Keyword.fetch!(opts, :name)
    prefix = Keyword.fetch!(opts, :prefix)

    unless String.ends_with?(prefix, "/") do
      raise ArgumentError, "prefix must end with '/', got: #{inspect(prefix)}"
    end

    ensure_prefix_unclaimed!(prefix)
    Supervisor.start_link(__MODULE__, opts, name: name)
  end

  defp ensure_prefix_unclaimed!(prefix) do
    prefix_key = {__MODULE__, :prefix, prefix}

    case :persistent_term.get(prefix_key, nil) do
      nil ->
        :ok

      existing_name ->
        if Process.whereis(existing_name) != nil do
          raise ArgumentError,
                "prefix #{inspect(prefix)} is already claimed by supervisor #{inspect(existing_name)}"
        end
    end
  end

  defp claim_prefix!(prefix, name) do
    prefix_key = {__MODULE__, :prefix, prefix}

    case :persistent_term.get(prefix_key, nil) do
      nil ->
        :ok

      ^name ->
        :persistent_term.erase(prefix_key)

      existing_name ->
        if Process.whereis(existing_name) == nil do
          :persistent_term.erase(prefix_key)
        else
          raise ArgumentError,
                "prefix #{inspect(prefix)} is already claimed by supervisor #{inspect(existing_name)}"
        end
    end

    :persistent_term.put(prefix_key, name)
  end

  @doc false
  def child_spec(opts) do
    %{
      id: Keyword.get(opts, :name, __MODULE__),
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor,
      restart: :permanent,
      shutdown: Keyword.get(opts, :supervisor_shutdown_timeout_ms, 60_000)
    }
  end

  @doc """
  Stores a new DurableServer child without starting it.

  Takes the same child spec as `start_child/3`.

  The child is stored as permanent, so LifecycleManager starts it on a following
  discovery pass, on any eligible node.

  ## Returns

  - `:ok` - The child is stored
  - `{:error, :already_exists}` - The key has a stored state, which is left
    unchanged. This includes a child that discovery doesn't start: one that is
    stopped permanently, permanently crashed, cordoned, or being deleted.
  - `{:error, :supervisor_unavailable}` - The local supervisor is not running or
    is restarting
  - `{:error, reason}` - The storage backend could not encode or write the state.
    After a failed write, the child may still be stored.

  ## Examples

      :ok = DurableServer.Supervisor.create_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{initial_value: 42}}
      )
  """
  @spec create_child(atom(), {module(), keyword()}) :: :ok | {:error, term()}
  def create_child(supervisor, {module, init_arg}) do
    init_arg = validate_child_init_arg!(module, init_arg, "create_child")

    with {:ok, config} <- fetch_config(supervisor) do
      DurableServer.__create_request__(supervisor, {module, init_arg}, config)
    end
  end

  def create_child(_supervisor, child_spec) do
    raise ArgumentError,
          "create_child expects {Module, key: \"...\", initial_state: %{...}}, got: #{inspect(child_spec)}"
  end

  @doc """
  Starts a DurableServer child process under this supervisor.

  New children are placed using the existing least-busy eligible-node ranking,
  with the local node considered alongside remote nodes. Explicit local starts,
  automatic restarts, and sticky placement retain their existing behavior.

  The child spec is `{Module, key: key, initial_state: initial_state}`.
  `:initial_state` is required: a map for GenServers, or `{state_name, data}` for
  modules using `behaviour: :gen_statem`. Before the first `init/1` or
  `init/2` call, DurableServer passes it through the module's `dump_state/1`,
  the configured backend's encode/decode path, and then `load_state/2`. This
  means the dumped initial state must be encodable by the configured backend,
  and `load_state/2` receives the backend-decoded shape.

  ## Options

  - `:local_only` - When `true`, the child will only be started on the local node.
    If the local node is at capacity, returns `{:error, {:capacity_limit, reason}}`
    instead of attempting remote placement. Default: `false`.
  - `:max_placement_retries` - Maximum number of remote nodes to try per placement
    round, in addition to local. Set to `0` for local-only placement. Default: `3`.
    Ignored when `local_only: true`.
  - `:existing` - When `true`, start the child only from its stored state.
    Returns `{:error, :not_found}` when the store says no state exists, and
    `{:error, {:storage_unavailable, reason}}` when the stored state could not
    be read, after retrying a read error that may pass (#{@stored_read_attempts}
    attempts in all, within `:timeout`). Default: `false`.
  - `:placement_timeout` - Maximum time in milliseconds to keep retrying placement.
    If all placement attempts fail, the caller retries with fresh eligible nodes every
    #{@placement_retry_interval}ms until the deadline. Useful during rolling deploys when
    nodes are temporarily unavailable. Set to `nil` to disable. Default: `#{@default_placement_timeout}`ms.
  - `:timeout` - Maximum total time in milliseconds to wait for the child bootstrap to
    complete, including internal retries. Returns `{:error, :timeout}` on expiration.
    Set to `:infinity` to disable. Default: `#{@default_start_child_timeout}`ms.

  Returns `{:error, :supervisor_unavailable}` without attempting a start when the
  local supervisor is not running or is restarting.

  ## Examples

      # Start with init args
      {:ok, {pid, meta}} = DurableServer.Supervisor.start_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{initial_value: 42}}
      )

      # Start locally only — never attempt remote placement
      {:ok, {pid, meta}} = DurableServer.Supervisor.start_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{}},
        local_only: true
      )

      # Retry placement for up to 15 seconds during rolling deploys
      {:ok, {pid, meta}} = DurableServer.Supervisor.start_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{}},
        placement_timeout: 15_000
      )

      # The server module must use DurableServer
      defmodule MyServer do
        use DurableServer, vsn: 1

        def init(%{initial_value: value}, info) do
          {:ok, %{value: value, key: info.key}, meta: %{my: "meta"}}
        end
      end
  """
  def start_child(supervisor, child_spec, opts \\ [])

  def start_child(supervisor, {module, init_arg}, opts) do
    init_arg = validate_child_init_arg!(module, init_arg, "start_child")

    __start_child__(supervisor, {module, init_arg, nil}, opts)
  end

  def start_child(_supervisor, child_spec, _opts) do
    raise ArgumentError,
          "start_child expects {Module, key: \"...\", initial_state: %{...}}, got: #{inspect(child_spec)}"
  end

  @doc false
  def __start_child__(supervisor, child_spec, opts \\ [])

  def __start_child__(supervisor, {module, init_arg, boot_info}, opts)
      when is_map(boot_info) or is_nil(boot_info) do
    init_arg = validate_child_init_arg!(module, init_arg, "__start_child__")

    do_start_child_with_init_arg(supervisor, {module, init_arg, boot_info}, opts)
  end

  def __start_child__(_supervisor, child_spec, _opts) do
    raise ArgumentError,
          "__start_child__ expects {Module, init_arg, boot_info}, got: #{inspect(child_spec)}"
  end

  defp validate_child_init_arg!(module, args, function_name) when is_list(args) do
    args = Keyword.validate!(args, [:key, :initial_state])

    key =
      case Keyword.fetch(args, :key) do
        {:ok, key} when is_binary(key) ->
          key

        {:ok, other} ->
          raise ArgumentError, "#{function_name} :key must be a binary, got: #{inspect(other)}"

        :error ->
          raise ArgumentError, "#{function_name} requires :key"
      end

    validate_durable_key!(key, function_name)

    initial_state =
      case Keyword.fetch(args, :initial_state) do
        {:ok, initial_state} ->
          # Callers may route to workers with callback modules unavailable here.
          # The destination validates the state when it receives the start request.
          if Code.ensure_loaded?(module) do
            case {DurableServer.__callback_behaviour__(module), initial_state} do
              {GenServer, %{} = initial_state} ->
                initial_state

              {:gen_statem, {_name, _data} = initial_state} ->
                initial_state

              {GenServer, other} ->
                raise ArgumentError,
                      "#{function_name} :initial_state must be a map, got: #{inspect(other)}"

              {:gen_statem, other} ->
                raise ArgumentError,
                      "#{function_name} :initial_state must be {state_name, data}, got: #{inspect(other)}"
            end
          else
            initial_state
          end

        :error ->
          raise ArgumentError, "#{function_name} requires :initial_state"
      end

    args
    |> Keyword.put(:key, key)
    |> Keyword.put(:initial_state, initial_state)
  end

  defp validate_child_init_arg!(_module, init_arg, function_name) do
    raise ArgumentError,
          "#{function_name} expects {Module, key: \"...\", initial_state: %{...}}, got: #{inspect(init_arg)}"
  end

  defp validate_durable_key!(key, function_name) do
    if key == "__nodes" or String.starts_with?(key, "__nodes/") do
      raise ArgumentError,
            "#{function_name} :key uses the reserved internal namespace __nodes/: #{inspect(key)}"
    end

    :ok
  end

  defp do_start_child_with_init_arg(supervisor, {module, init_arg, boot_info}, opts) do
    opts =
      Keyword.validate!(opts, [
        :max_placement_retries,
        :local_only,
        :placement_timeout,
        :existing,
        :timeout
      ])

    local_only = Keyword.get(opts, :local_only, false)
    timeout = caller_timeout!(opts)
    caller_deadline_ms = deadline_after_timeout(timeout)
    reply_to = :erlang.alias()

    try do
      max_placement_retries =
        if local_only, do: 0, else: Keyword.get(opts, :max_placement_retries, 3)

      placement_timeout = Keyword.get(opts, :placement_timeout, @default_placement_timeout)

      # When max_placement_retries is 0, this is a remote placement call from another node.
      # Wait for the supervisor tree to be ready before touching ETS/Group-backed state.
      if max_placement_retries == 0 do
        case wait_until_ready(supervisor,
               timeout: @remote_placement_ready_timeout,
               poll_interval: 50
             ) do
          :ok ->
            :ok

          {:error, :timeout} ->
            Logger.warning(
              "DurableServer.Supervisor #{inspect(supervisor)} not ready after #{@remote_placement_ready_timeout}ms on remote placement"
            )

            throw({:error, :not_ready})
        end
      end

      with {:ok, config} <- fetch_config(supervisor),
           {:ok, boot_info} <-
             check_existing(
               config,
               init_arg,
               boot_info,
               Keyword.get(opts, :existing, false),
               caller_deadline_ms
             ) do
        child_spec = {module, init_arg, boot_info}

        # New starts rank local alongside the other nodes. Keep targeted/preloaded
        # starts and already-running children on their existing paths.
        ranked_start? =
          max_placement_retries > 0 and is_nil(boot_info) and
            is_nil(lookup(supervisor, Keyword.fetch!(init_arg, :key)))

        if ranked_start? do
          # A zero placement timeout means one attempt round, not a zero-length
          # bootstrap deadline. The caller timeout still bounds that round.
          placement_deadline_ms =
            if placement_timeout == 0,
              do: caller_deadline_ms,
              else:
                earlier_deadline(
                  caller_deadline_ms,
                  deadline_after_optional_timeout(placement_timeout)
                )

          try_placement_with_retry(
            supervisor,
            child_spec,
            max_placement_retries,
            placement_deadline_ms,
            include_local: true,
            reply_to: reply_to,
            retry: placement_timeout != 0
          )
        else
          case do_start_child(supervisor, child_spec, 0, caller_deadline_ms, reply_to) do
            {:ok, result} ->
              {:ok, result}

            {:error, {:capacity_limit, reason}} when max_placement_retries > 0 ->
              Logger.info("""
              DurableServer local capacity exceeded for #{inspect(module)} on #{Node.self()}
              Reason: #{inspect(reason)}
              Attempting remote placement (max retries: #{max_placement_retries})
              """)

              placement_deadline_ms = deadline_after_optional_timeout(placement_timeout)

              try_placement_with_retry(
                supervisor,
                child_spec,
                max_placement_retries,
                earlier_deadline(caller_deadline_ms, placement_deadline_ms)
              )

            error ->
              error
          end
        end
      end
    after
      :erlang.unalias(reply_to)
    end
  end

  defp check_existing(_config, _init_arg, boot_info, false, _deadline_ms), do: {:ok, boot_info}

  defp check_existing(config, init_arg, _boot_info, true, deadline_ms) do
    key = Keyword.fetch!(init_arg, :key)
    storage_key = config.prefix <> key

    case read_stored_object(config, storage_key, true, deadline_ms) do
      {:ok, %{body: body, etag: etag}} ->
        {:ok, preloaded_boot_info(body, etag)}

      :not_found ->
        {:error, :not_found}

      {:error, reason} ->
        {:error, {:storage_unavailable, reason}}
    end
  end

  # Reads a child's stored object. Only the store saying the object doesn't
  # exist is `:not_found`. Any other failure is retried while it may pass and
  # the caller's deadline allows, then returned as it is: it says nothing about
  # whether the object exists.
  defp read_stored_object(config, storage_key, consistent, deadline_ms) do
    read = fn ->
      StorageBackend.get_object(config.storage_backend, storage_key, consistent: consistent)
    end

    case retry_read(read, deadline_ms) do
      {:ok, %{body: _body, etag: _etag}} = ok -> ok
      {:error, :not_found} -> :not_found
      {:error, reason} -> {:error, reason}
    end
  end

  # Runs `read` again while it fails for a reason that may pass and the
  # deadline (`nil` for none) leaves room for the backoff.
  defp retry_read(read, deadline_ms, attempt \\ 1) do
    case read.() do
      {:error, reason} = error when reason != :not_found ->
        delay_ms =
          @stored_read_retry_base_ms * attempt + :rand.uniform(@stored_read_retry_base_ms)

        if attempt < @stored_read_attempts and retryable_read_error?(reason) and
             retry_fits_deadline?(deadline_ms, delay_ms) do
          Process.sleep(delay_ms)
          retry_read(read, deadline_ms, attempt + 1)
        else
          error
        end

      result ->
        result
    end
  end

  # The object store answers any failed response but a 404 with :bad_gateway.
  defp retryable_read_error?(reason)
       when reason in [:bad_gateway, :timeout, :closed, :econnrefused, :econnreset],
       do: true

  defp retryable_read_error?(%Req.TransportError{}), do: true
  defp retryable_read_error?(%Mint.TransportError{}), do: true
  defp retryable_read_error?(%Mint.HTTPError{}), do: true
  defp retryable_read_error?(_reason), do: false

  defp retry_fits_deadline?(deadline_ms, delay_ms) do
    case remaining_timeout_ms(deadline_ms) do
      :infinity -> true
      remaining_ms -> remaining_ms > delay_ms
    end
  end

  defp preloaded_boot_info(body, etag, opts \\ []) do
    boot_info = %{
      preloaded: %{body: body, etag: etag},
      is_sticky_local: Keyword.get(opts, :is_sticky_local, false)
    }

    case Keyword.fetch(opts, :restart_attempt_node) do
      {:ok, restart_attempt_node} when is_binary(restart_attempt_node) ->
        Map.put(boot_info, :restart_attempt_node, restart_attempt_node)

      :error ->
        boot_info
    end
  end

  defp boot_info_preloaded_object(nil), do: nil
  defp boot_info_preloaded_object(%{} = boot_info) when map_size(boot_info) == 0, do: nil

  defp boot_info_preloaded_object(
         %{
           preloaded: %{body: %StoredState{}, etag: _etag} = preloaded,
           is_sticky_local: is_sticky_local
         } = boot_info
       )
       when is_boolean(is_sticky_local) and map_size(boot_info) == 2 and
              map_size(preloaded) == 2,
       do: preloaded

  defp boot_info_preloaded_object(
         %{
           preloaded: %{body: %StoredState{}, etag: _etag} = preloaded,
           is_sticky_local: is_sticky_local,
           restart_attempt_node: restart_attempt_node
         } = boot_info
       )
       when is_boolean(is_sticky_local) and is_binary(restart_attempt_node) and
              map_size(boot_info) == 3 and map_size(preloaded) == 2,
       do: preloaded

  defp caller_timeout!(opts) when is_list(opts) do
    case Keyword.get(opts, :timeout, @default_start_child_timeout) do
      :infinity ->
        :infinity

      timeout when is_integer(timeout) and timeout > 0 ->
        timeout

      other ->
        raise ArgumentError,
              ":timeout must be a positive integer or :infinity, got: #{inspect(other)}"
    end
  end

  defp deadline_after_timeout(:infinity), do: nil

  defp deadline_after_timeout(timeout_ms) when is_integer(timeout_ms) and timeout_ms > 0 do
    System.monotonic_time(:millisecond) + timeout_ms
  end

  defp deadline_after_optional_timeout(nil), do: nil
  defp deadline_after_optional_timeout(:infinity), do: nil

  defp deadline_after_optional_timeout(timeout_ms)
       when is_integer(timeout_ms) and timeout_ms >= 0 do
    System.monotonic_time(:millisecond) + timeout_ms
  end

  defp earlier_deadline(nil, nil), do: nil
  defp earlier_deadline(deadline_ms, nil), do: deadline_ms
  defp earlier_deadline(nil, deadline_ms), do: deadline_ms

  defp earlier_deadline(left_deadline_ms, right_deadline_ms),
    do: min(left_deadline_ms, right_deadline_ms)

  defp deadline_exceeded?(nil), do: false

  defp deadline_exceeded?(deadline_ms) when is_integer(deadline_ms) do
    remaining_timeout_ms(deadline_ms) == 0
  end

  defp remaining_timeout_ms(nil), do: :infinity

  defp remaining_timeout_ms(deadline_ms) when is_integer(deadline_ms) do
    max(deadline_ms - System.monotonic_time(:millisecond), 0)
  end

  defp timeout_option(deadline_ms) do
    case remaining_timeout_ms(deadline_ms) do
      :infinity -> :infinity
      timeout_ms -> max(timeout_ms, 1)
    end
  end

  defp do_start_child(
         supervisor,
         {module, init_arg, _boot_info},
         retries,
         _deadline_ms,
         _reply_to
       )
       when retries > @max_start_child_tries do
    key = Keyword.fetch!(init_arg, :key)

    raise RuntimeError,
          "#{inspect(supervisor)} failed to `DurableServer.Supervisor.start_child` for #{inspect(module)} (key=#{key}) after #{@max_start_child_tries} tries"
  end

  defp do_start_child(
         supervisor,
         {module, init_arg, boot_info},
         retries,
         deadline_ms,
         reply_to
       ) do
    if deadline_exceeded?(deadline_ms) do
      {:error, :timeout}
    else
      key = Keyword.fetch!(init_arg, :key)

      # Check group first to avoid spawning a process that will just fail at registration
      case lookup(supervisor, key) do
        {pid, meta} when node(pid) == node() ->
          # Local pid - verify it's actually alive before returning already_started
          if Process.alive?(pid) do
            {:error, {:already_started, {pid, meta}}}
          else
            do_start_child_after_local_capacity_check(
              supervisor,
              module,
              init_arg,
              boot_info,
              key,
              retries,
              deadline_ms,
              reply_to
            )
          end

        {pid, meta} ->
          # Remote pid - trust syn
          {:error, {:already_started, {pid, meta}}}

        nil ->
          do_start_child_after_local_capacity_check(
            supervisor,
            module,
            init_arg,
            boot_info,
            key,
            retries,
            deadline_ms,
            reply_to
          )
      end
    end
  end

  defp do_start_child_after_local_capacity_check(
         supervisor,
         module,
         init_arg,
         boot_info,
         key,
         retries,
         deadline_ms,
         reply_to
       ) do
    # Reject before spawning a local child when this node is draining.
    case reserve_local_start_capacity(supervisor, module, boot_info) do
      {:ok, capacity_reservation} ->
        try do
          do_start_child_inner(
            supervisor,
            module,
            init_arg,
            boot_info,
            key,
            retries,
            deadline_ms,
            reply_to,
            capacity_reservation
          )
        after
          LifecycleManager.cancel_capacity_reservation(capacity_reservation)
        end

      {:error, {:capacity_limit, _reason}} = error ->
        error
    end
  end

  defp reserve_local_start_capacity(supervisor, module, boot_info) do
    case LifecycleManager.reserve_capacity(
           supervisor,
           module,
           local_start_capacity_opts(boot_info)
         ) do
      {:ok, reservation} -> {:ok, reservation}
      {:error, {:limit_reached, reason, _details}} -> {:error, {:capacity_limit, reason}}
    end
  end

  defp local_start_capacity_opts(%{
         preloaded: %{body: %StoredState{}, etag: _etag},
         is_sticky_local: true
       }),
       do: [bypass_disk_check: true]

  defp local_start_capacity_opts(_boot_info), do: []

  defp do_start_child_inner(
         supervisor,
         module,
         init_arg,
         boot_info,
         key,
         retries,
         deadline_ms,
         reply_to,
         capacity_reservation
       ) do
    dynamic_sup = get_dynamic_supervisor(supervisor)
    config = __get_config__(supervisor)
    init_ref = make_ref()
    init_from = {init_ref, self(), reply_to}

    child_spec =
      Supervisor.child_spec(
        {DurableServer,
         %{
           module: module,
           init_from: init_from,
           init_arg: init_arg,
           boot_info: boot_info,
           supervisor_name: supervisor,
           config: config
         }},
        id: key
      )

    case DynamicSupervisor.start_child(dynamic_sup, child_spec) do
      {:ok, pid} ->
        LifecycleManager.commit_capacity_reservation(capacity_reservation, pid)
        monitor_ref = Process.monitor(pid)
        timeout_ms = remaining_timeout_ms(deadline_ms)

        result =
          if timeout_ms == :infinity do
            receive do
              {^init_ref, :ignore} ->
                :ignore

              {^init_ref, {:error, {:restart_claimed, claim_node}}} ->
                handle_restart_claim_race(
                  supervisor,
                  module,
                  init_arg,
                  boot_info,
                  key,
                  claim_node,
                  retries,
                  deadline_ms,
                  reply_to
                )

              {^init_ref, {:error, reason}} ->
                {:error, reason}

              {^init_ref, meta} ->
                {:ok, {pid, meta}}

              {:DOWN, ^monitor_ref, :process, ^pid, {:shutdown, {:durable, :ignored}}} ->
                :ignore

              {:DOWN, ^monitor_ref, :process, ^pid,
               {:shutdown, {:durable, {:init_failed, reason}}}} ->
                {:error, reason}

              {:DOWN, ^monitor_ref, :process, ^pid, reason} ->
                receive do
                  {^init_ref, :ignore} ->
                    :ignore

                  {^init_ref, {:error, init_reason}} ->
                    {:error, init_reason}
                after
                  0 ->
                    {:error, reason}
                end
            end
          else
            receive do
              {^init_ref, :ignore} ->
                :ignore

              {^init_ref, {:error, {:restart_claimed, claim_node}}} ->
                handle_restart_claim_race(
                  supervisor,
                  module,
                  init_arg,
                  boot_info,
                  key,
                  claim_node,
                  retries,
                  deadline_ms,
                  reply_to
                )

              {^init_ref, {:error, reason}} ->
                {:error, reason}

              {^init_ref, meta} ->
                {:ok, {pid, meta}}

              {:DOWN, ^monitor_ref, :process, ^pid, {:shutdown, {:durable, :ignored}}} ->
                :ignore

              {:DOWN, ^monitor_ref, :process, ^pid,
               {:shutdown, {:durable, {:init_failed, reason}}}} ->
                {:error, reason}

              {:DOWN, ^monitor_ref, :process, ^pid, reason} ->
                receive do
                  {^init_ref, :ignore} ->
                    :ignore

                  {^init_ref, {:error, init_reason}} ->
                    {:error, init_reason}
                after
                  0 ->
                    {:error, reason}
                end
            after
              timeout_ms ->
                {:error, :timeout}
            end
          end

        Process.demonitor(monitor_ref, [:flush])
        result

      :ignore ->
        timeout_ms = remaining_timeout_ms(deadline_ms)

        if timeout_ms == :infinity do
          receive do
            {^init_ref, :ignore} ->
              :ignore

            {^init_ref, {:error, {:already_started, pid}}} ->
              handle_already_started_race(
                supervisor,
                module,
                init_arg,
                boot_info,
                key,
                pid,
                retries,
                deadline_ms,
                reply_to
              )

            {^init_ref, {:error, {:restart_claimed, claim_node}}} ->
              handle_restart_claim_race(
                supervisor,
                module,
                init_arg,
                boot_info,
                key,
                claim_node,
                retries,
                deadline_ms,
                reply_to
              )

            {^init_ref, {:error, reason}} ->
              {:error, reason}
          end
        else
          receive do
            {^init_ref, :ignore} ->
              :ignore

            {^init_ref, {:error, {:already_started, pid}}} ->
              handle_already_started_race(
                supervisor,
                module,
                init_arg,
                boot_info,
                key,
                pid,
                retries,
                deadline_ms,
                reply_to
              )

            {^init_ref, {:error, {:restart_claimed, claim_node}}} ->
              handle_restart_claim_race(
                supervisor,
                module,
                init_arg,
                boot_info,
                key,
                claim_node,
                retries,
                deadline_ms,
                reply_to
              )

            {^init_ref, {:error, reason}} ->
              {:error, reason}
          after
            timeout_ms ->
              {:error, :timeout}
          end
        end

      {:error, :max_children} ->
        {:error, {:capacity_limit, :max_children_total}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp handle_already_started_race(
         _supervisor,
         _module,
         _init_arg,
         _boot_info,
         _key,
         :deleting,
         _retries,
         _deadline_ms,
         _reply_to
       ) do
    {:error, {:already_started, :deleting}}
  end

  defp handle_already_started_race(
         supervisor,
         module,
         init_arg,
         boot_info,
         _key,
         :noproc,
         retries,
         deadline_ms,
         reply_to
       ) do
    do_start_child(
      supervisor,
      {module, init_arg, boot_info},
      retries + 1,
      deadline_ms,
      reply_to
    )
  end

  defp handle_already_started_race(
         supervisor,
         module,
         init_arg,
         boot_info,
         key,
         pid,
         retries,
         deadline_ms,
         reply_to
       )
       when is_pid(pid) do
    # wait up to 100ms * max retries (2.5s) for metadata to be synced before giving up on retries
    if retries > 0, do: Process.sleep(250)

    # we raced a start, retry start child to grab raced pid's metadata
    # node-local group meta will be immediately there, but remote node meta could still be in flight (or pid is already DOWN)
    # if we find there is nothing in the registry, we RPC out to get remote node's meta.
    # if we find nothing there, we retry the start + lookup combo which will either get
    # the already started pid and its now synced metadata, or we end up starting ourselves up to @max_start_child_tries tries
    case lookup(supervisor, key) do
      {pid, meta} ->
        {:error, {:already_started, {pid, meta}}}

      nil ->
        remote_node = node(pid)

        # If we raced group registration, immediately try to rpc out to the owning node for its node-local
        # group metadata - as long as the node appears healthy.
        #
        # If the node does not appear healthy, we retry the start
        case LifecycleManager.lookup_node_health(%{
               supervisor: supervisor,
               node_str: to_string(remote_node)
             }) do
          {:healthy, _node_ref} ->
            try do
              report_placement_diagnostic(supervisor, :race_lookup_erpc_attempt)

              case safe_erpc_call(node(pid), __MODULE__, :lookup, [supervisor, key]) do
                {pid, meta} when is_pid(pid) ->
                  {:error, {:already_started, {pid, meta}}}

                nil ->
                  Logger.info(
                    "node-local metadata missing from #{inspect(node(pid))} so assuming raced pid is gone. Retrying start for #{inspect(key)}"
                  )

                  do_start_child(
                    supervisor,
                    {module, init_arg, boot_info},
                    retries + 1,
                    deadline_ms,
                    reply_to
                  )
              end
            catch
              # erpc infrastructure failures (noconnection, timeout, etc.)
              # Node appeared healthy but RPC failed - retry start since the
              # "winning" process is likely gone
              :error, {:erpc, erpc_reason} ->
                report_placement_diagnostic(supervisor, :race_lookup_erpc_error)

                report_placement_diagnostic(
                  supervisor,
                  {:race_lookup_erpc_error, erpc_reason}
                )

                Logger.info(
                  "erpc to #{inspect(node(pid))} failed (#{inspect(erpc_reason)}), retrying start for #{inspect(key)}"
                )

                do_start_child(
                  supervisor,
                  {module, init_arg, boot_info},
                  retries + 1,
                  deadline_ms,
                  reply_to
                )
            end

          unhealthy when unhealthy in [:stale, :unknown] ->
            Logger.info(
              "node #{inspect(node(pid))} no longer healthy, so assuming raced pid is gone. Retrying start for #{inspect(key)}"
            )

            do_start_child(
              supervisor,
              {module, init_arg, boot_info},
              retries + 1,
              deadline_ms,
              reply_to
            )
        end
    end
  end

  defp handle_restart_claim_race(
         supervisor,
         module,
         init_arg,
         boot_info,
         key,
         claim_node,
         retries,
         deadline_ms,
         reply_to
       )
       when is_binary(claim_node) do
    case lookup(supervisor, key) do
      {pid, meta} ->
        {:error, {:already_started, {pid, meta}}}

      nil ->
        case LifecycleManager.lookup_node_health(%{supervisor: supervisor, node_str: claim_node}) do
          {:healthy, _node_ref} ->
            remaining_ms = remaining_timeout_ms(deadline_ms)

            cond do
              restart_claim_race_final_retry?(retries, remaining_ms) ->
                do_start_child(
                  supervisor,
                  {module, init_arg, boot_info},
                  retries + 1,
                  deadline_ms,
                  reply_to
                )

              remaining_ms == 0 ->
                {:error, :timeout}

              true ->
                wait_ms =
                  case remaining_ms do
                    :infinity -> @restart_claim_race_poll_ms
                    timeout_ms -> min(@restart_claim_race_poll_ms, max(timeout_ms, 1))
                  end

                Process.sleep(wait_ms)

                handle_restart_claim_race(
                  supervisor,
                  module,
                  init_arg,
                  boot_info,
                  key,
                  claim_node,
                  retries,
                  deadline_ms,
                  reply_to
                )
            end

          unhealthy when unhealthy in [:stale, :unknown] ->
            do_start_child(
              supervisor,
              {module, init_arg, boot_info},
              retries + 1,
              deadline_ms,
              reply_to
            )
        end
    end
  end

  defp handle_restart_claim_race(
         supervisor,
         module,
         init_arg,
         boot_info,
         _key,
         _claim_node,
         retries,
         deadline_ms,
         reply_to
       ) do
    do_start_child(
      supervisor,
      {module, init_arg, boot_info},
      retries + 1,
      deadline_ms,
      reply_to
    )
  end

  defp restart_claim_race_final_retry?(0, remaining_ms)
       when is_integer(remaining_ms) and remaining_ms in 1..@restart_claim_race_poll_ms,
       do: true

  defp restart_claim_race_final_retry?(_retries, _remaining_ms), do: false

  defp try_placement(
         supervisor,
         {module, init_arg, boot_info} = child_spec,
         max_retries,
         deadline,
         opts \\ []
       ) do
    key = Keyword.fetch!(init_arg, :key)

    {sticky_placement, sticky_meta} =
      case boot_info_preloaded_object(boot_info) do
        %{body: body} ->
          {
            __get_augmented_sticky_placement__(supervisor, module, key, body),
            extract_meta_from_body(key, supervisor, body)
          }

        nil ->
          {nil, nil}
      end

    candidate_limit =
      max(max_retries * @placement_candidate_pool_multiplier, @placement_candidate_pool_min)

    eligible_nodes =
      LifecycleManager.find_eligible_nodes(supervisor, module,
        include_local: Keyword.get(opts, :include_local, false),
        limit: candidate_limit,
        key: key,
        sticky_placement: sticky_placement,
        sticky_meta: sticky_meta
      )
      |> prioritize_placement_nodes(supervisor, max_retries)

    case eligible_nodes do
      [] ->
        Logger.warning("""
        DurableServer: No eligible nodes found for #{inspect(module)}
        All nodes may be at capacity or unreachable
        """)

        {:error, {:capacity_limit, :no_available_nodes}}

      nodes ->
        try_nodes(supervisor, child_spec, nodes,
          include_local: Keyword.get(opts, :include_local, false),
          reply_to: Keyword.get(opts, :reply_to),
          key: key,
          sticky_placement: sticky_placement,
          sticky_meta: sticky_meta,
          deadline: deadline
        )
    end
  end

  # Prioritizes placement targets to avoid timeout storms:
  # 1) Prefer connected nodes first
  # 2) Skip nodes currently in timeout cooldown
  # 3) If no connected targets remain, allow disconnected nodes as fallback
  defp prioritize_placement_nodes(nodes, supervisor, max_retries)
       when is_list(nodes) and is_atom(supervisor) and is_integer(max_retries) do
    connected_set = [node() | Node.list()] |> MapSet.new()

    {connected_nodes, disconnected_nodes} =
      Enum.split_with(nodes, fn node -> MapSet.member?(connected_set, node) end)

    connected_candidates =
      connected_nodes
      |> Enum.reject(&placement_node_in_timeout_cooldown?(supervisor, &1))

    disconnected_candidates =
      disconnected_nodes
      |> Enum.reject(&placement_node_in_timeout_cooldown?(supervisor, &1))
      |> Enum.map(fn node ->
        report_placement_diagnostic(supervisor, :remote_placement_node_disconnected_skip)

        node
      end)

    candidates =
      case connected_candidates do
        [_ | _] -> connected_candidates
        [] -> disconnected_candidates
      end

    # Local is an extra candidate, not part of the remote attempt budget.
    remote_candidates = candidates |> Enum.reject(&(&1 == node())) |> Enum.take(max_retries)
    Enum.filter(candidates, &(&1 == node() or &1 in remote_candidates))
  end

  defp placement_node_in_timeout_cooldown?(supervisor, node)
       when is_atom(supervisor) and is_atom(node) do
    node_str = to_string(node)

    %{circuit_breaker: %CircuitBreaker{} = circuit_breaker} = __get_config__(supervisor)

    case CircuitBreaker.check_placement_node_timeout_circuit_breaker(
           circuit_breaker,
           node_str
         ) do
      :ok ->
        false

      {:circuit_open, _cooldown_ms} ->
        report_placement_diagnostic(supervisor, :remote_placement_node_cooldown_skip)

        true
    end
  rescue
    _ -> false
  end

  defp remote_start_child_args({module, init_arg, boot_info}),
    do: {{module, init_arg, boot_info}, [max_placement_retries: 0]}

  defp mark_placement_node_timeout(supervisor, node) when is_atom(supervisor) and is_atom(node) do
    node_str = to_string(node)
    %{circuit_breaker: %CircuitBreaker{} = circuit_breaker} = __get_config__(supervisor)

    :ok =
      CircuitBreaker.trip_placement_node_timeout_circuit_breaker(
        circuit_breaker,
        node_str,
        @placement_node_timeout_cooldown_ms
      )

    report_placement_diagnostic(supervisor, :remote_placement_node_cooldown_trip)
    :ok
  rescue
    _ -> :ok
  end

  defp try_placement_with_retry(supervisor, child_spec, max_retries, deadline, opts \\ []) do
    case try_placement(supervisor, child_spec, max_retries, deadline, opts) do
      {:ok, result} ->
        {:ok, result}

      {:error, {:capacity_limit, reason}} = error
      when reason in [:no_available_nodes, :all_placement_attempts_failed] ->
        if Keyword.get(opts, :retry, true) and deadline != nil and
             System.monotonic_time(:millisecond) + @placement_retry_interval < deadline do
          Process.sleep(@placement_retry_interval)
          try_placement_with_retry(supervisor, child_spec, max_retries, deadline, opts)
        else
          error
        end

      error ->
        error
    end
  end

  defp extract_meta_from_body(key, supervisor_name, %StoredState{meta: %Meta{} = meta}) do
    config = __get_config__(supervisor_name)
    %{meta | key: key, prefix: config.prefix}
  end

  defp extract_meta_from_body(_key, _supervisor_name, _body), do: nil

  # Get the sticky placement for a key, augmented with any new module config levels
  # This is the single source of truth for getting sticky placement - it handles:
  # 1. Extracting from body if provided (avoids duplicate S3 lookup)
  # 2. Loading from storage if body not provided
  # 3. Augmenting with new module config levels (e.g. :any added after process started)
  # Augments an already-extracted sticky_placement with module config (e.g. :any).
  # Use this when meta.sticky_placement is already available to avoid a redundant S3 GET.
  @doc false
  def __augment_sticky_placement__(supervisor, module, persisted_sticky_placement) do
    module_config = __get_sticky_placement_for_module__(supervisor, module)
    augment_with_module_config(persisted_sticky_placement, module_config)
  end

  @doc false
  def __get_augmented_sticky_placement__(supervisor, module, key, body \\ nil) do
    # Extract or load the persisted sticky placement
    persisted =
      if body do
        meta = extract_meta_from_body(key, supervisor, body)
        meta && meta.sticky_placement
      else
        config = __get_config__(supervisor)
        storage_key = config.prefix <> key

        case StorageBackend.get_object(config.storage_backend, storage_key, consistent: false) do
          {:ok, %{body: body}} ->
            meta = extract_meta_from_body(key, supervisor, body)
            meta && meta.sticky_placement

          {:error, _} ->
            nil
        end
      end

    # Get module config and augment
    module_config = __get_sticky_placement_for_module__(supervisor, module)
    augment_with_module_config(persisted, module_config)
  end

  # Sync persisted sticky_placement's :any level with current module config.
  # Adds :any if module config has it but persisted doesn't (server started before :any was added).
  # Strips :any if persisted has it but module config doesn't (config removed :any).
  defp augment_with_module_config(nil, _module_config), do: nil
  defp augment_with_module_config(persisted, nil), do: persisted
  defp augment_with_module_config([], _module_config), do: []

  defp augment_with_module_config(persisted, module_config)
       when is_list(persisted) and is_list(module_config) do
    has_any? =
      Enum.any?(persisted, fn
        %{env_var: :any} -> true
        _ -> false
      end)

    module_has_any? = Keyword.has_key?(module_config, :any)

    cond do
      module_has_any? and not has_any? ->
        persisted ++ [%{env_var: :any, value: :any}]

      has_any? and not module_has_any? ->
        Enum.reject(persisted, fn
          %{env_var: :any} -> true
          _ -> false
        end)

      true ->
        persisted
    end
  end

  defp try_nodes(supervisor, child_spec, nodes, placement_opts \\ [])

  defp try_nodes(_supervisor, _child_spec, [], _placement_opts) do
    {:error, {:capacity_limit, :all_placement_attempts_failed}}
  end

  defp try_nodes(supervisor, child_spec, [target | rest], placement_opts)
       when target == node() do
    case do_start_child(
           supervisor,
           child_spec,
           0,
           Keyword.get(placement_opts, :deadline),
           Keyword.fetch!(placement_opts, :reply_to)
         ) do
      {:error, {:capacity_limit, _reason}} ->
        try_nodes(supervisor, child_spec, rest, placement_opts)

      result ->
        result
    end
  end

  defp try_nodes(
         supervisor,
         {module, _init_arg, _boot_info} = child_spec,
         [node | rest],
         placement_opts
       ) do
    Logger.info("Attempting to place #{inspect(module)} on remote node #{inspect(node)}")
    report_placement_diagnostic(supervisor, :remote_placement_erpc_attempt)
    shutdown_retries = Keyword.get(placement_opts, :shutdown_retries, 0)
    deadline = Keyword.get(placement_opts, :deadline)
    erpc_timeout_ms = __placement_erpc_timeout_ms__(supervisor, node, deadline)
    {remote_child_spec, remote_opts} = remote_start_child_args(child_spec)
    remote_opts = Keyword.put(remote_opts, :timeout, erpc_timeout_ms)

    # NOTE: we MUST pass max_placement_retries: 0 to prevent recursive retry on the other side
    try do
      if erpc_timeout_ms == 0 do
        throw({:error, :placement_deadline_expired})
      end

      result =
        safe_erpc_call(
          node,
          __MODULE__,
          :__start_child__,
          [
            supervisor,
            remote_child_spec,
            remote_opts
          ],
          erpc_timeout_ms
        )

      case result do
        {:ok, {pid, meta}} ->
          Logger.info("Successfully placed #{inspect(module)} on #{inspect(node)}")
          {:ok, {pid, meta}}

        {:error, {:already_started, {pid, meta}}} ->
          Logger.info("Found already started #{inspect(module)} on #{inspect(node)}")
          {:ok, {pid, meta}}

        {:error, {:capacity_limit, reason}} ->
          Logger.info(
            "Node #{inspect(node)} also at capacity: #{inspect(reason)}, trying next node"
          )

          try_nodes(supervisor, child_spec, rest, placement_opts)

        {:error, other} ->
          Logger.error("Failed to start on #{inspect(node)}: #{inspect(other)}, trying next node")

          try_nodes(supervisor, child_spec, rest, placement_opts)
      end
    catch
      :throw, {:error, :placement_deadline_expired} ->
        {:error, :timeout}

      :throw, {:error, :not_ready} ->
        report_placement_diagnostic(supervisor, :remote_placement_not_ready)
        Logger.warning("Node #{inspect(node)} not ready (still starting up), trying next node")

        try_nodes(supervisor, child_spec, rest, placement_opts)

      :error, {:erpc, erpc_reason} ->
        if erpc_reason in [:timeout, :noconnection] do
          mark_placement_node_timeout(supervisor, node)
        end

        report_placement_diagnostic(supervisor, :remote_placement_erpc_error)
        report_placement_diagnostic(supervisor, {:remote_placement_erpc_error, erpc_reason})

        Logger.warning(
          "ERPC to #{inspect(node)} failed: #{inspect(erpc_reason)} (timeout=#{erpc_timeout_ms}ms), trying next node"
        )

        try_nodes(supervisor, child_spec, rest, placement_opts)

      :exit, {:exception, {:shutdown, _}} when rest == [] and shutdown_retries < 1 ->
        # All nodes exhausted due to shutdown - wait briefly and retry with fresh node list
        Logger.warning(
          "Node #{inspect(node)} is shutting down and no nodes left, waiting for cluster to stabilize"
        )

        Process.sleep(@shutdown_placement_attempt_wait_timeout)

        fresh_nodes =
          LifecycleManager.find_eligible_nodes(supervisor, module,
            limit: 3,
            include_local: Keyword.get(placement_opts, :include_local, false),
            key: Keyword.get(placement_opts, :key),
            sticky_placement: Keyword.get(placement_opts, :sticky_placement),
            sticky_meta: Keyword.get(placement_opts, :sticky_meta)
          )
          |> prioritize_placement_nodes(supervisor, 3)

        case fresh_nodes do
          [] ->
            {:error, {:capacity_limit, :all_placement_attempts_failed}}

          nodes ->
            try_nodes(
              supervisor,
              child_spec,
              nodes,
              Keyword.put(placement_opts, :shutdown_retries, shutdown_retries + 1)
            )
        end

      :exit, {:exception, {:shutdown, _}} ->
        Logger.warning("Node #{inspect(node)} is shutting down, trying next node")

        try_nodes(supervisor, child_spec, rest, placement_opts)

      kind, reason ->
        # Catch-all for unexpected remote errors (e.g., ArgumentError from missing ETS
        # tables during shutdown). Treat as node failure and try next node instead of
        # crashing the caller.
        Logger.warning(
          "Unexpected #{kind} from #{inspect(node)}: #{inspect(reason)}, trying next node"
        )

        try_nodes(supervisor, child_spec, rest, placement_opts)
    end
  end

  @doc false
  def __placement_erpc_timeout_ms__(supervisor, node, deadline)
      when is_atom(supervisor) and is_atom(node) do
    configured_timeout = placement_erpc_timeout_ms(supervisor, node)

    case remaining_timeout_ms(deadline) do
      :infinity -> configured_timeout
      remaining_ms -> min(configured_timeout, remaining_ms)
    end
  end

  defp placement_erpc_timeout_ms(supervisor, node)
       when is_atom(supervisor) and is_atom(node) do
    local_region = lookup_local_region(supervisor)
    remote_region = lookup_node_region(supervisor, node)

    %{
      placement_erpc_timeout_same_region_ms: same_region_timeout_ms,
      placement_erpc_timeout_cross_region_ms: cross_region_timeout_ms
    } = __get_config__(supervisor)

    if is_binary(local_region) and is_binary(remote_region) and local_region == remote_region do
      same_region_timeout_ms
    else
      cross_region_timeout_ms
    end
  end

  defp lookup_local_region(supervisor) when is_atom(supervisor) do
    %{placement_region: region} = __get_config__(supervisor)
    region
  rescue
    _ -> nil
  end

  defp lookup_node_region(supervisor, node) when is_atom(supervisor) and is_atom(node) do
    node_str = to_string(node)

    case LifecycleManager.lookup_node_health(%{supervisor: supervisor, node_str: node_str}) do
      {:healthy, node_health} when is_map(node_health) ->
        heartbeat_meta =
          case Map.get(node_health, :heartbeat_meta) do
            %{} = map -> map
            _ -> %{}
          end

        Map.get(heartbeat_meta, "placement_region")

      _ ->
        nil
    end
  rescue
    _ -> nil
  end

  @doc """
  Ensures a DurableServer child process is started under this supervisor.

  Unlike `start_child/2`, this function first checks the registry for an existing
  process before attempting to start a new one. This is useful when you want to
  ensure a process exists but don't know if it's already running.

  The child spec is `{Module, key: key, initial_state: initial_state}`.
  `:initial_state` is required: a map for GenServers, or `{state_name, data}` for
  modules using `behaviour: :gen_statem`. If a new process is started
  and no persisted state exists yet, DurableServer passes `:initial_state`
  through the module's `dump_state/1`, the configured backend's encode/decode
  path, and then `load_state/2` before `init/1` or `init/2`. This means the
  dumped initial state must be encodable by the configured backend, and
  `load_state/2` receives the backend-decoded shape.

  ## Options

  - `:local_only` - When `true`, the child will only be started on the local node.
    Skips sticky placement preferences and never attempts remote placement.
    If the local node is at capacity, returns `{:error, {:capacity_limit, reason}}`.
    Default: `false`.
  - `:max_placement_retries` - Maximum number of remote nodes to try per placement
    round, in addition to local. Set to `0` for local-only placement. Default: `3`.
    Ignored when `local_only: true`.
  - `:existing` - When `true`, start the child only from its stored state.
    Returns `{:error, :not_found}` when the store says no state exists, and
    `{:error, {:storage_unavailable, reason}}` when the stored state could not
    be read, after retrying a read error that may pass (#{@stored_read_attempts}
    attempts in all, within `:timeout`). Default: `false`.
  - `:placement_timeout` - Maximum time in milliseconds to keep retrying placement.
    When set, if all placement attempts fail, retries with fresh eligible nodes every
    #{@placement_retry_interval}ms until the deadline. Default: `nil` (no retry).
  - `:timeout` - Maximum total time in milliseconds to wait for the process to be
    found or bootstrapped. Returns `{:error, :timeout}` on expiration, unless a
    live storage lock is found without a reachable Group entry. Set to `:infinity`
    to disable. Default: `#{@default_start_child_timeout}`ms.

  ## Returns

  - `{:ok, {pid, meta}}` - Process is running (either found or newly started)
  - `{:error, {:unreachable, pid}}` - Storage has a live lock for `pid`, but no
    Group metadata became reachable before the registration-race wait expired
  - `{:error, :supervisor_unavailable}` - The local supervisor is not running,
    is restarting, or has begun its final shutdown teardown, so no acquisition
    was attempted. Retryable once the supervisor is running again.
  - `{:error, reason}` - Failed to start the process

  ## Examples

      # Will start if not running, or return existing process
      {:ok, {pid, meta}} = DurableServer.Supervisor.ensure_started_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{initial_value: 42}}
      )

      # Ensure locally only — never attempt remote placement
      {:ok, {pid, meta}} = DurableServer.Supervisor.ensure_started_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{}},
        local_only: true
      )

      # Calling again returns the same process
      {:ok, {^pid, ^meta}} = DurableServer.Supervisor.ensure_started_child(
        MyApp.DurableSup,
        {MyServer, key: "server_1", initial_state: %{initial_value: 42}}
      )
  """
  def ensure_started_child(supervisor, child_spec, opts \\ [])

  def ensure_started_child(supervisor, {module, init_arg}, opts) do
    init_arg = validate_child_init_arg!(module, init_arg, "ensure_started_child")

    __ensure_started_child__(supervisor, {module, init_arg, nil}, opts)
  end

  def ensure_started_child(_supervisor, child_spec, _opts) do
    raise ArgumentError,
          "ensure_started_child expects {Module, key: \"...\", initial_state: %{...}}, got: #{inspect(child_spec)}"
  end

  @doc false
  def __ensure_started_child__(supervisor, child_spec, opts \\ [])

  def __ensure_started_child__(supervisor, {module, init_arg, boot_info}, opts)
      when is_map(boot_info) or is_nil(boot_info) do
    init_arg = validate_child_init_arg!(module, init_arg, "__ensure_started_child__")
    child_spec = {module, init_arg, boot_info}

    opts =
      Keyword.validate!(opts, [
        :max_placement_retries,
        :local_only,
        :placement_timeout,
        :existing,
        :timeout
      ])

    key = ensure_started_child_key!(init_arg)
    singleflight_key = {:ensure_started_child, key, module}
    deadline_ms = deadline_after_timeout(caller_timeout!(opts))

    do_ensure_started_child_with_deadline(
      supervisor,
      module,
      key,
      child_spec,
      opts,
      singleflight_key,
      deadline_ms
    )
  end

  def __ensure_started_child__(_supervisor, child_spec, _opts) do
    raise ArgumentError,
          "__ensure_started_child__ expects {Module, init_arg, boot_info}, got: #{inspect(child_spec)}"
  end

  defp do_ensure_started_child_with_deadline(
         supervisor,
         module,
         key,
         child_spec,
         opts,
         singleflight_key,
         deadline_ms
       ) do
    if deadline_exceeded?(deadline_ms) do
      {:error, :timeout}
    else
      singleflight_wait_timeout_ms = ensure_started_singleflight_wait_timeout_ms(deadline_ms)

      case with_supervisor_singleflight(
             supervisor,
             singleflight_key,
             singleflight_wait_timeout_ms,
             fn ->
               do_ensure_started_child(supervisor, module, key, child_spec, opts, deadline_ms)
             end,
             %{
               leader: :ensure_started_singleflight_leader,
               waiter: :ensure_started_singleflight_waiter,
               owner_down: :ensure_started_singleflight_owner_down,
               wait_timeout: :ensure_started_singleflight_wait_timeout
             }
           ) do
        {:result, result} ->
          result

        :retry ->
          do_ensure_started_child_with_deadline(
            supervisor,
            module,
            key,
            child_spec,
            opts,
            singleflight_key,
            deadline_ms
          )
      end
    end
  end

  defp do_ensure_started_child(supervisor, module, key, child_spec, opts, deadline_ms) do
    case lookup(supervisor, key) do
      {pid, meta} ->
        {:ok, {pid, meta}}

      nil ->
        # The singleflight claim does not keep the supervisor alive: its config
        # table can disappear while this acquisition runs.
        case fetch_config(supervisor) do
          {:ok, config} ->
            ensure_started_missing_child(
              supervisor,
              module,
              key,
              child_spec,
              opts,
              deadline_ms,
              config
            )

          {:error, :supervisor_unavailable} = error ->
            error
        end
    end
  end

  defp ensure_started_missing_child(
         supervisor,
         module,
         key,
         child_spec,
         opts,
         deadline_ms,
         config
       ) do
    {_, init_arg, _boot_info} = child_spec
    local_only = Keyword.get(opts, :local_only, false)
    # ensure_started_child should be single-attempt by default so hot paths
    # can control retry policy at the caller boundary.
    placement_timeout = Keyword.get(opts, :placement_timeout, nil)

    placement_deadline_ms =
      earlier_deadline(deadline_ms, deadline_after_optional_timeout(placement_timeout))

    # Try to fetch stored object to check sticky placement before attempting local start
    storage_key = config.prefix <> key
    existing = Keyword.get(opts, :existing, false)

    read = read_stored_object(config, storage_key, existing, deadline_ms)

    {stored_object, sticky_placement} =
      case read do
        {:ok, %{body: body, etag: etag}} ->
          # Get augmented sticky placement (handles module config updates like :any)
          augmented_placement =
            __get_augmented_sticky_placement__(supervisor, module, key, body)

          {{:ok, %{body: body, etag: etag}}, augmented_placement}

        # Without existing: true, a child whose state couldn't be read starts
        # as before: its init reads and claims the stored state itself.
        _missing_or_unreadable ->
          {nil, nil}
      end

    case {existing, read} do
      {true, :not_found} ->
        {:error, :not_found}

      {true, {:error, reason}} ->
        {:error, {:storage_unavailable, reason}}

      _start ->
        # Check if we should respect sticky placement and skip local start
        # Also track matching_level for time-gated fallback when remote placement fails
        # Also track if local node matches sticky level 0 with a SPECIFIC env var (for disk check bypass)
        # When local_only: true, never skip local — ignore sticky placement preferences
        {should_skip_local, is_sticky_local, matching_level} =
          if local_only do
            {_should_skip_local = false, _is_sticky_local = false, _matching_level = nil}
          else
            case sticky_placement do
              nil ->
                # No sticky placement, proceed with normal placement.
                {_should_skip_local = false, _is_sticky_local = false, _matching_level = nil}

              [%{env_var: :any, value: :any} | _] ->
                # First level is :any, so local node is acceptable but we don't know
                # if data is specifically here (could have been on any node)
                {_should_skip_local = false, _is_sticky_local = false, _matching_level = 0}

              placement ->
                # Have specific sticky placement (first element is not :any)
                # Check if local node matches
                env_var_names =
                  DurableServer.Supervisor.collect_sticky_placement_env_vars(supervisor)

                my_env_vars =
                  env_var_names
                  |> Enum.map(fn var_name -> {var_name, System.get_env(var_name)} end)
                  |> Enum.into(%{})

                # Check if we match any level (0 = exact, 1 = less specific, etc.)
                my_matching_level =
                  Enum.find_index(placement, fn preference ->
                    case preference do
                      %{env_var: :any, value: :any} ->
                        true

                      %{env_var: env_var, value: expected_value} ->
                        Map.get(my_env_vars, env_var) == expected_value

                      _ ->
                        false
                    end
                  end)

                # Skip local start only if we don't match level 0 (exact match)
                # This ensures servers stay on their sticky placement node for specific matches
                if my_matching_level == 0 do
                  # Level 0 match with specific env var - use local, bypass disk check
                  # (we know it's specific because :any at level 0 is handled above)
                  {_should_skip_local = false, _is_sticky_local = true, my_matching_level}
                else
                  # Level > 0 match or nil (no match) - skip local to try remote first
                  {_should_skip_local = true, _is_sticky_local = false, my_matching_level}
                end
            end
          end

        child_spec_with_boot_info =
          case stored_object do
            {:ok, %{body: body, etag: etag}} ->
              {module, init_arg,
               preloaded_boot_info(body, etag, is_sticky_local: is_sticky_local)}

            nil ->
              child_spec
          end

        # If we should skip local due to sticky placement, go straight to remote placement
        cond do
          should_skip_local ->
            Logger.info(
              "Skipping local start for #{key} due to sticky placement mismatch (level=#{inspect(matching_level)}), trying remote placement"
            )

            await_sticky_placement(
              supervisor,
              module,
              key,
              stored_object,
              child_spec_with_boot_info,
              matching_level,
              placement_deadline_ms,
              deadline_ms
            )

          true ->
            # Rank new children; persisted children retain their local/sticky path.
            start_opts =
              opts
              |> Keyword.delete(:existing)
              |> Keyword.put_new(:placement_timeout, nil)
              |> Keyword.put(:timeout, timeout_option(deadline_ms))

            case __start_child__(
                   supervisor,
                   child_spec_with_boot_info,
                   start_opts
                 ) do
              {:ok, {pid, meta}} ->
                {:ok, {pid, meta}}

              {:error, {:already_started, other}} ->
                normalize_already_started_result(supervisor, key, other, deadline_ms)

              :ignore ->
                :ignore

              {:error, reason} ->
                {:error, reason}
            end
        end
    end
  end

  defp ensure_started_child_key!(init_arg), do: Keyword.fetch!(init_arg, :key)

  defp ensure_started_singleflight_wait_timeout_ms(deadline_ms) do
    case remaining_timeout_ms(deadline_ms) do
      :infinity ->
        @ensure_started_singleflight_wait_timeout_ms

      timeout_ms ->
        min(timeout_ms, @ensure_started_singleflight_wait_timeout_ms)
    end
  end

  defp normalize_already_started_result(_supervisor, _key, {pid, meta}, _deadline_ms)
       when is_pid(pid),
       do: {:ok, {pid, meta}}

  defp normalize_already_started_result(_supervisor, _key, :deleting, _deadline_ms),
    do: {:error, {:already_started, :deleting}}

  defp normalize_already_started_result(_supervisor, _key, :noproc, _deadline_ms),
    do: {:error, {:unreachable, :noproc}}

  defp normalize_already_started_result(supervisor, key, pid, deadline_ms) when is_pid(pid) do
    await_group_registration_or_unreachable(
      supervisor,
      key,
      pid,
      deadline_ms
    )
  end

  defp await_group_registration_or_unreachable(supervisor, key, pid, wait_deadline_ms) do
    case lookup(supervisor, key) do
      {^pid, meta} ->
        {:ok, {pid, meta}}

      _ ->
        remaining_ms = remaining_timeout_ms(wait_deadline_ms)

        if remaining_ms == 0 do
          {:error, {:unreachable, pid}}
        else
          sleep_ms =
            case remaining_ms do
              :infinity -> @already_started_registration_poll_ms
              timeout_ms -> min(@already_started_registration_poll_ms, timeout_ms)
            end

          Process.sleep(sleep_ms)
          await_group_registration_or_unreachable(supervisor, key, pid, wait_deadline_ms)
        end
    end
  end

  defp with_supervisor_singleflight(
         supervisor,
         singleflight_key,
         wait_timeout_ms,
         fun,
         diagnostics
       )
       when is_atom(supervisor) and is_integer(wait_timeout_ms) and wait_timeout_ms > 0 and
              is_function(fun, 0) and is_map(diagnostics) do
    owner_registry = ensure_started_singleflight_registry_name(supervisor)
    waiters_registry = ensure_started_singleflight_waiters_registry_name(supervisor)

    case safe_registry_register(owner_registry, singleflight_key, :singleflight_owner) do
      {:ok, _owner_pid} ->
        report_singleflight_diagnostic(supervisor, diagnostics, :leader)

        # Ownership ends before the waiters are told. A waiter only waits once
        # it has registered and then still found this owner, so it registered
        # before the dispatch and is told. A caller that arrives later finds no
        # owner and retries; it would otherwise wait for a completion that was
        # already sent.
        result =
          try do
            fun.()
          after
            safe_registry_unregister(owner_registry, singleflight_key)
          end

        dispatch_ensure_started_singleflight_result(
          waiters_registry,
          singleflight_key,
          result
        )

        {:result, result}

      {:error, {:already_registered, owner_pid}} ->
        report_singleflight_diagnostic(supervisor, diagnostics, :waiter)

        wait_for_supervisor_singleflight_owner(
          supervisor,
          owner_registry,
          waiters_registry,
          singleflight_key,
          owner_pid,
          wait_timeout_ms,
          diagnostics
        )

      {:error, :registry_unavailable} ->
        # The singleflight registries stop before the rest of the tree during
        # shutdown and are absent while the supervisor is down or restarting.
        # Running the acquisition here would bypass deduplication and then fail
        # on the supervisor's missing config table.
        {:result, {:error, :supervisor_unavailable}}
    end
  end

  defp safe_registry_register(registry, key, value) do
    Registry.register(registry, key, value)
  rescue
    ArgumentError -> {:error, :registry_unavailable}
  end

  defp wait_for_supervisor_singleflight_owner(
         supervisor,
         owner_registry,
         waiters_registry,
         singleflight_key,
         owner_pid,
         wait_timeout_ms,
         diagnostics
       )
       when is_atom(supervisor) and is_atom(owner_registry) and is_atom(waiters_registry) and
              is_pid(owner_pid) and is_integer(wait_timeout_ms) and wait_timeout_ms > 0 and
              is_map(diagnostics) do
    if owner_pid == self() do
      :retry
    else
      case acquire_singleflight_waiter_guard(supervisor, singleflight_key, wait_timeout_ms) do
        {:error, reason} when reason in [:supervisor_unavailable, :singleflight_overloaded] ->
          {:result, {:error, reason}}

        {:ok, guard_ref} ->
          waiter_ref = make_ref()
          reply_alias = :erlang.alias()
          monitor_ref = Process.monitor(owner_pid)

          result =
            try do
              case __register_singleflight_waiter__(
                     owner_registry,
                     waiters_registry,
                     singleflight_key,
                     owner_pid,
                     {waiter_ref, reply_alias}
                   ) do
                :wait ->
                  receive do
                    {:singleflight_done, ^singleflight_key, ^waiter_ref, singleflight_result} ->
                      {:result, singleflight_result}

                    {:DOWN, ^monitor_ref, :process, ^owner_pid, _reason} ->
                      report_singleflight_diagnostic(supervisor, diagnostics, :owner_down)

                      :retry
                  after
                    wait_timeout_ms ->
                      report_singleflight_diagnostic(supervisor, diagnostics, :wait_timeout)

                      case Registry.lookup(owner_registry, singleflight_key) do
                        [] ->
                          :retry

                        [{new_owner_pid, _value}]
                        when is_pid(new_owner_pid) and new_owner_pid != owner_pid ->
                          {:follow_owner, new_owner_pid}

                        _ ->
                          :retry
                      end
                  end

                :retry ->
                  :retry

                {:follow_owner, new_owner_pid} ->
                  {:follow_owner, new_owner_pid}
              end
            after
              :erlang.unalias(reply_alias)
              flush_singleflight_done(singleflight_key, waiter_ref)
              Process.demonitor(monitor_ref, [:flush])
              safe_registry_unregister(waiters_registry, singleflight_key)
              SingleflightGuard.release(guard_ref)
            end

          case result do
            {:follow_owner, new_owner_pid} ->
              wait_for_supervisor_singleflight_owner(
                supervisor,
                owner_registry,
                waiters_registry,
                singleflight_key,
                new_owner_pid,
                wait_timeout_ms,
                diagnostics
              )

            other ->
              other
          end
      end
    end
  rescue
    ArgumentError -> :retry
  end

  defp acquire_singleflight_waiter_guard(supervisor, singleflight_key, wait_timeout_ms) do
    with {:ok, %{max_singleflight_waiters_per_key_module: max_waiters}} <-
           fetch_config(supervisor) do
      SingleflightGuard.acquire(supervisor, singleflight_key, wait_timeout_ms, max_waiters)
    end
  end

  @doc false
  def __register_singleflight_waiter__(
        owner_registry,
        waiters_registry,
        singleflight_key,
        owner_pid,
        waiter_value
      )
      when is_atom(owner_registry) and is_atom(waiters_registry) and is_pid(owner_pid) do
    case Registry.register(waiters_registry, singleflight_key, waiter_value) do
      {:ok, _} ->
        case Registry.lookup(owner_registry, singleflight_key) do
          [{^owner_pid, _value}] -> :wait
          [{new_owner_pid, _value}] when is_pid(new_owner_pid) -> {:follow_owner, new_owner_pid}
          [] -> :retry
        end

      {:error, {:already_registered, _pid}} ->
        :retry
    end
  rescue
    ArgumentError -> :retry
  end

  defp report_singleflight_diagnostic(supervisor, diagnostics, key)
       when is_atom(supervisor) and is_map(diagnostics) and is_atom(key) do
    case Map.fetch(diagnostics, key) do
      {:ok, diagnostic_key} when is_atom(diagnostic_key) ->
        report_placement_diagnostic(supervisor, diagnostic_key)

      _ ->
        :ok
    end
  end

  defp dispatch_ensure_started_singleflight_result(waiters_registry, singleflight_key, result)
       when is_atom(waiters_registry) do
    Registry.dispatch(waiters_registry, singleflight_key, fn entries ->
      Enum.each(entries, fn {_pid, {waiter_ref, reply_alias}} ->
        send(reply_alias, {:singleflight_done, singleflight_key, waiter_ref, result})
      end)
    end)

    :ok
  rescue
    ArgumentError ->
      :ok
  end

  defp safe_registry_unregister(registry, key) when is_atom(registry) do
    Registry.unregister(registry, key)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp flush_singleflight_done(singleflight_key, waiter_ref) do
    receive do
      {:singleflight_done, ^singleflight_key, ^waiter_ref, _singleflight_result} ->
        flush_singleflight_done(singleflight_key, waiter_ref)
    after
      0 ->
        :ok
    end
  end

  # When the local node doesn't match sticky placement, poll Group.lookup and attempt
  # remote placement in a loop until the deadline. The server may be restarted on its
  # preferred node by LM discovery — we just need to wait for it to appear in Group.
  # If deadline passes, fall back to the sticky time gate logic.
  defp await_sticky_placement(
         supervisor,
         module,
         key,
         stored_object,
         child_spec,
         matching_level,
         placement_deadline_ms,
         caller_deadline_ms
       ) do
    # First attempt remote placement (single round, no retry loop — we handle retry here)
    case try_placement(supervisor, child_spec, 3, placement_deadline_ms) do
      {:ok, result} ->
        {:ok, result}

      {:error, {:capacity_limit, reason}}
      when reason in [:no_available_nodes, :all_placement_attempts_failed] ->
        if placement_deadline_ms != nil and
             System.monotonic_time(:millisecond) + @placement_retry_interval <
               placement_deadline_ms do
          Process.sleep(@placement_retry_interval)

          # Re-check Group — the server may have been restarted on its preferred node
          case lookup(supervisor, key) do
            {pid, meta} ->
              {:ok, {pid, meta}}

            nil ->
              await_sticky_placement(
                supervisor,
                module,
                key,
                stored_object,
                child_spec,
                matching_level,
                placement_deadline_ms,
                caller_deadline_ms
              )
          end
        else
          # Deadline exhausted — fall back to sticky time gate
          maybe_fallback_to_local_with_sticky_gate(
            supervisor,
            module,
            key,
            stored_object,
            child_spec,
            matching_level,
            reason,
            caller_deadline_ms
          )
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  # When remote placement fails after a sticky mismatch, check the time gate for
  # our matching level before falling back to local. Uses the same cumulative delay
  # logic as LifecycleManager.can_claim_at_level?/3:
  # unlock_after_ms = sum of delays for all levels before ours.
  #
  # e.g. config [MACHINE: 2min, REGION: 4min, any: 0]:
  #   level 0 (MACHINE) → unlock after 0ms (immediate)
  #   level 1 (REGION)  → unlock after 2min
  #   level 2 (any)     → unlock after 2+4=6min
  defp maybe_fallback_to_local_with_sticky_gate(
         supervisor,
         module,
         key,
         stored_object,
         child_spec,
         matching_level,
         placement_error_reason,
         deadline_ms
       ) do
    delays =
      case __get_sticky_placement_for_module__(supervisor, module) do
        nil -> []
        list -> Enum.map(list, fn {_env_var, delay} -> delay end)
      end

    gate_passed =
      case {matching_level, stored_object} do
        {nil, _} ->
          # No match at any level — this node is never eligible
          false

        {level, {:ok, %{body: body}}} ->
          unlock_after_ms = delays |> Enum.take(level) |> Enum.sum()
          meta = extract_meta_from_body(key, supervisor, body)
          meta && !Meta.last_heartbeat_within_ms(meta, unlock_after_ms)

        {_level, nil} ->
          # No stored object — shouldn't normally reach here since sticky_placement
          # comes from the stored object, but allow fallback to be safe
          true
      end

    if gate_passed do
      Logger.info(
        "Sticky placement time gate passed for #{key} (level=#{matching_level}), falling back to local start"
      )

      fallback_to_local_start(supervisor, child_spec, deadline_ms)
    else
      Logger.info(
        "Sticky placement time gate not yet passed for #{key} (level=#{inspect(matching_level)}), " <>
          "not falling back to local (#{placement_error_reason})"
      )

      {:error, {:sticky_placement, placement_error_reason}}
    end
  end

  defp fallback_to_local_start(supervisor, child_spec, deadline_ms) do
    {_, init_arg, _boot_info} = child_spec
    key = ensure_started_child_key!(init_arg)

    case __start_child__(supervisor, child_spec,
           max_placement_retries: 0,
           timeout: timeout_option(deadline_ms)
         ) do
      {:ok, {pid, meta}} ->
        {:ok, {pid, meta}}

      {:error, {:already_started, other}} ->
        normalize_already_started_result(supervisor, key, other, deadline_ms)

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Terminates a specific DurableServer child process gracefully.

  The child will be given time to sync its state before termination.
  """
  def terminate_child(supervisor_name, pid) when is_atom(supervisor_name) and is_pid(pid) do
    Logger.debug(fn -> "terminating #{inspect(pid)} for #{inspect(supervisor_name)}" end)

    # A PID does not identify its behaviour; GenServer and :gen_statem share the call protocol.
    GenServer.call(pid, {@durable, {:stop_with_status, :stopped_graceful, :normal}})
  end

  def terminate_child(supervisor_name, key) when is_atom(supervisor_name) and is_binary(key) do
    Logger.debug(fn -> "looking up pid to terminate #{key} for #{inspect(supervisor_name)}" end)

    case lookup(supervisor_name, key) do
      {pid, _} -> terminate_child(supervisor_name, pid)
      nil -> {:error, :noproc}
    end
  end

  @doc """
  Terminates a specific DurableServer child process gracefully, and unmark it for permanent restart.

  Useful to stop a previously permanently started durable server so that it won't be considered a
  candidated for permanent restart in the future.

  The child will be given time to sync its state before termination.
  """
  def terminate_child_permanent(supervisor_name, pid)
      when is_atom(supervisor_name) and is_pid(pid) do
    Logger.info(fn ->
      "terminating #{inspect(pid)} (permanently) for #{inspect(supervisor_name)}"
    end)

    GenServer.call(pid, {@durable, {:stop_with_status, :stopped_permanent, :normal}})
  end

  def terminate_child_permanent(supervisor_name, key)
      when is_atom(supervisor_name) and is_binary(key) do
    Logger.info(fn ->
      "looking up pid to terminate (permanently) #{key} for #{inspect(supervisor_name)}"
    end)

    case lookup(supervisor_name, key) do
      {pid, _} -> terminate_child_permanent(supervisor_name, pid)
      nil -> {:error, :noproc}
    end
  end

  @doc """
  Terminates a DurableServer child and cordons it from future starts.

  A cordoned server stores `status: :cordoned` and is ineligible for both
  LifecycleManager restarts and explicit `start_child/3` or
  `ensure_started_child/3` calls until `uncordon_child/2` is called.

  If the server is running, the process performs its final persistence with
  `status: :cordoned`. If the server is not running but has stored state, this
  CAS-updates the stored status directly.

  ## Options

  - `:timeout` - maximum time in milliseconds to wait for a running process to
    stop and confirm the cordon (default: `5000`)
  """
  def terminate_and_cordon_child(supervisor, pid_or_key, opts \\ [])

  def terminate_and_cordon_child(supervisor, pid_or_key, opts)
      when (is_pid(pid_or_key) or is_binary(pid_or_key)) and is_list(opts) do
    opts = Keyword.validate!(opts, [:timeout])
    timeout = Keyword.get(opts, :timeout, 5000)
    config = __get_config__(supervisor)
    DurableServer.__cordon_request__(supervisor, pid_or_key, timeout, config)
  end

  @doc """
  Clears a cordon by changing `status: :cordoned` back to `:stopped_graceful`.

  This makes the server eligible for explicit starts again. If the server is
  permanent, LifecycleManager may also restart it after the cordon is cleared.
  """
  def uncordon_child(supervisor, key) when is_atom(supervisor) and is_binary(key) do
    config = __get_config__(supervisor)
    DurableServer.__uncordon_request__(supervisor, key, config)
  end

  defp terminate_child_for_rehome(
         supervisor_name,
         pid,
         restart_attempt_node,
         ttl_ms,
         timeout_ms
       )
       when is_atom(supervisor_name) and is_pid(pid) and is_binary(restart_attempt_node) and
              is_integer(ttl_ms) and ttl_ms > 0 and is_integer(timeout_ms) and timeout_ms > 0 do
    Logger.debug(fn ->
      "terminating #{inspect(pid)} for rehome under #{inspect(supervisor_name)}"
    end)

    try do
      GenServer.call(
        pid,
        {@durable, {:stop_for_rehome, restart_attempt_node, ttl_ms, :normal}},
        timeout_ms
      )
    catch
      :exit, reason -> {:error, {:shutdown_call_failed, reason}}
    end
  end

  @doc """
  Rehomes a DurableServer child to a different node, bypassing sticky placement.

  This is useful for manual rebalancing or administrative operations. The operation:

  1. Terminates the process gracefully on its current node (if running)
  2. Starts the process on the target node (or any eligible node if no target specified)

  ## Parameters

  - `supervisor` - The DurableServer.Supervisor name
  - `child_spec` - The child spec tuple `{module, key: "...", initial_state: %{...}}`
  - `opts` - Options:
    - `:target_node` - Specific node atom to place on (optional, defaults to best available)
    - `:force` - If true, ignore sticky placement entirely (default: true)

  ## Returns

  - `{:ok, {pid, meta}}` - Successfully rehomed the process
  - `{:error, reason}` - Failed to rehome

  ## Examples

      # Rehome to a specific node
      {:ok, {pid, meta}} = DurableServer.Supervisor.rehome_child(
        MySup,
        {MyServer, key: "server_1", initial_state: %{}},
        target_node: :"node2@host"
      )

      # Rehome to any available node (ignoring sticky placement)
      {:ok, {pid, meta}} = DurableServer.Supervisor.rehome_child(
        MySup,
        {MyServer, key: "server_1", initial_state: %{}}
      )
  """
  def rehome_child(supervisor, {module, init_arg}, opts \\ []) do
    init_arg = validate_child_init_arg!(module, init_arg, "rehome_child")

    opts = Keyword.validate!(opts, [:target_node, :force, :shutdown_timeout])
    shutdown_timeout = Keyword.get(opts, :shutdown_timeout, 15_000)
    key = Keyword.fetch!(init_arg, :key)
    singleflight_key = {:rehome_child, key, module}
    wait_timeout_ms = max(shutdown_timeout, @ensure_started_singleflight_wait_timeout_ms)

    case with_supervisor_singleflight(
           supervisor,
           singleflight_key,
           wait_timeout_ms,
           fn -> do_rehome_child(supervisor, {module, init_arg, nil}, opts, key) end,
           %{}
         ) do
      {:result, result} ->
        result

      :retry ->
        rehome_child(supervisor, {module, init_arg}, opts)
    end
  end

  defp do_rehome_child(supervisor, {module, init_arg, nil} = child_spec, opts, key)
       when is_atom(supervisor) and is_atom(module) and is_list(init_arg) and is_list(opts) and
              is_binary(key) do
    shutdown_timeout = Keyword.get(opts, :shutdown_timeout, 15_000)
    target_node = Keyword.get(opts, :target_node)
    force = Keyword.get(opts, :force, true)
    reservation_node = to_string(Node.self())
    reservation_ttl_ms = rehome_reservation_ttl_ms(supervisor)
    running_entry = lookup(supervisor, key)

    # Step 1: Terminate existing process if running
    require_reservation? = match?({_pid, _meta}, running_entry)

    stop_result =
      case running_entry do
        {pid, _meta} ->
          # Reserve restart ownership in the same final storage write that makes
          # the stopped object visible, otherwise LifecycleManager can claim it.
          Logger.info("Rehoming #{key}: terminating on #{node(pid)}")

          case terminate_child_for_rehome(
                 supervisor,
                 pid,
                 reservation_node,
                 reservation_ttl_ms,
                 shutdown_timeout
               ) do
            :ok ->
              monitor_ref = Process.monitor(pid)

              # Wait for the process to terminate
              receive do
                {:DOWN, ^monitor_ref, :process, ^pid, _reason} ->
                  :ok
              after
                shutdown_timeout ->
                  Process.demonitor(monitor_ref, [:flush])

                  Logger.warning(
                    "Process #{inspect(pid)} for #{key} did not terminate within #{shutdown_timeout}ms"
                  )

                  {:error, :shutdown_timeout}
              end

            {:error, _reason} = error ->
              error
          end

        nil ->
          :ok
      end

    with :ok <- stop_result,
         {:ok, child_spec} <-
           rehome_child_spec_with_reservation(
             supervisor,
             child_spec,
             key,
             reservation_node,
             require_reservation?
           ) do
      # Step 2: Start on target node or find best placement
      cond do
        target_node != nil ->
          # Explicit target node specified
          Logger.info("Rehoming #{key}: placing on specified target #{inspect(target_node)}")
          erpc_timeout_ms = placement_erpc_timeout_ms(supervisor, target_node)
          {remote_child_spec, remote_opts} = remote_start_child_args(child_spec)

          try do
            result =
              safe_erpc_call(
                target_node,
                __MODULE__,
                :__start_child__,
                [
                  supervisor,
                  remote_child_spec,
                  remote_opts
                ],
                erpc_timeout_ms
              )

            case result do
              {:ok, {pid, meta}} ->
                Logger.info("Successfully rehomed #{key} to #{inspect(target_node)}")
                {:ok, {pid, meta}}

              {:error, reason} ->
                Logger.error(
                  "Failed to rehome #{key} to #{inspect(target_node)}: #{inspect(reason)}"
                )

                {:error, reason}
            end
          catch
            :throw, {:error, :not_ready} ->
              Logger.error(
                "Node #{inspect(target_node)} not ready (still starting up) for rehoming #{key}"
              )

              {:error, :not_ready}

            :error, {:erpc, erpc_reason} ->
              if erpc_reason in [:timeout, :noconnection] do
                mark_placement_node_timeout(supervisor, target_node)
              end

              Logger.error("ERPC to #{inspect(target_node)} failed: #{inspect(erpc_reason)}")
              {:error, {:erpc, erpc_reason}}
          end

        force ->
          # Force placement ignoring sticky - try remote placement across all eligible nodes
          Logger.info("Rehoming #{key}: finding best available node (ignoring sticky placement)")

          eligible_nodes =
            LifecycleManager.find_eligible_nodes(supervisor, module,
              limit: 3,
              # Pass nil for both to ignore sticky placement
              key: nil,
              sticky_placement: nil
            )
            |> prioritize_placement_nodes(supervisor, 3)

          case eligible_nodes do
            [] ->
              # No remote nodes, try local
              Logger.info("No remote nodes available, trying local for rehoming #{key}")

              case __start_child__(
                     supervisor,
                     child_spec,
                     max_placement_retries: 0
                   ) do
                {:ok, {pid, meta}} ->
                  {:ok, {pid, meta}}

                {:error, {:already_started, other}} ->
                  normalize_already_started_result(supervisor, key, other, nil)

                {:error, reason} ->
                  {:error, reason}
              end

            nodes ->
              try_nodes(supervisor, child_spec, nodes)
          end

        true ->
          # Normal ensure_started logic (respects sticky)
          Logger.info("Rehoming #{key}: using normal placement logic")
          __ensure_started_child__(supervisor, child_spec)
      end
    end
  end

  defp rehome_reservation_ttl_ms(supervisor) when is_atom(supervisor) do
    %{restart_start_timeout_ms: restart_start_timeout_ms} = __get_config__(supervisor)
    LifecycleManager.__restart_claim_ttl_ms__(restart_start_timeout_ms)
  end

  defp rehome_child_spec_with_reservation(
         supervisor,
         {module, init_arg, _boot_info},
         key,
         reservation_node,
         require_reservation?
       )
       when is_atom(supervisor) and is_binary(key) and is_binary(reservation_node) and
              is_boolean(require_reservation?) do
    %{storage_backend: storage_backend, prefix: prefix} = __get_config__(supervisor)

    case DurableServer.fetch_stored_state(storage_backend, %{key: key, prefix: prefix},
           consistent: true
         ) do
      {:ok, %StoredState{meta: %Meta{} = meta, etag: etag} = stored_state} ->
        if require_reservation? and not rehome_reservation_matches?(meta, reservation_node) do
          {:error,
           {:rehome_reservation_lost,
            %{
              restart_attempt_node: meta.restart_attempt_node,
              restart_attempt_ttl: meta.restart_attempt_ttl
            }}}
        else
          {:ok,
           {module, init_arg,
            preloaded_boot_info(stored_state, etag, restart_attempt_node: reservation_node)}}
        end

      {:error, :not_found} when not require_reservation? ->
        {:ok, {module, init_arg, nil}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp rehome_reservation_matches?(%Meta{} = meta, reservation_node)
       when is_binary(reservation_node) do
    Meta.currently_restarting?(meta) and meta.restart_attempt_node == reservation_node
  end

  @doc """
  Terminates a DurableServer child process AND deletes its object storage.

  This permanently removes the server and all its persisted state. The operation:

  1. Finds the running process (if any) by PID or key
  2. Terminates the process gracefully (allowing final state sync)
  3. Deletes the object storage data

  ## Parameters

  - `supervisor` - The DurableServer.Supervisor name
  - `pid_or_key` - Either a PID of the running process or the key string

  ## Returns

  - `:ok` - Successfully terminated process and deleted storage
  - `{:error, reason}` - Failed to delete (process may still be terminated)

  ## Examples

      # Delete by PID
      :ok = DurableServer.Supervisor.terminate_and_delete_child(MySup, pid)

      # Delete by key
      :ok = DurableServer.Supervisor.terminate_and_delete_child(MySup, "user_123")
  """
  def terminate_and_delete_child(supervisor, pid_or_key, timeout \\ 5000)

  def terminate_and_delete_child(supervisor, pid_or_key, timeout)
      when (is_pid(pid_or_key) or is_binary(pid_or_key)) and is_integer(timeout) do
    config = __get_config__(supervisor)
    DurableServer.__delete_request__(supervisor, pid_or_key, timeout, config)
  end

  @doc """
  Returns the count of currently running DurableServer processes.
  """
  def count_children(supervisor) do
    dynamic_sup = get_dynamic_supervisor(supervisor)
    DynamicSupervisor.count_children(dynamic_sup)
  end

  @doc """
  Lists all currently running DurableServer child processes on this node's supervisor.
  """
  def which_children(supervisor) do
    dynamic_sup = get_dynamic_supervisor(supervisor)
    DynamicSupervisor.which_children(dynamic_sup)
  end

  @doc """
  Gets all global members matching this supervisor name on the cluster along with their metadata.

  Returns a map of all members in the form `%{key => {pid, meta}}`.

  ## Examples

      # Get all members for a supervisor
      DurableServer.Supervisor.global_members(MySup)
      #=> %{"user_1" => {#PID<0.123.0>, %{...}}, "user_2" => {#PID<0.124.0>, %{...}}}

      # Get only members for a specific module
      DurableServer.Supervisor.global_members(MySup, MyServer)
      #=> %{"user_1" => {#PID<0.123.0>, %{...}}}
  """
  def global_members(sup_name) when is_atom(sup_name) do
    sup_name
    |> supervisor_presence_nodes()
    |> Enum.reduce(%{}, fn node, acc ->
      Map.merge(acc, fetch_global_members_from_node(node, sup_name))
    end)
  end

  def global_members(sup_name, module) when is_atom(sup_name) and is_atom(module) do
    module_group_prefix = __module_group_prefix__(module)

    sup_name
    |> Group.members(module_group_prefix, extract_meta: & &1)
    |> Enum.reduce(%{}, fn {pid, meta}, acc ->
      if node(pid) == Node.self() && !Process.alive?(pid) do
        acc
      else
        Map.put(acc, meta.key, {pid, meta})
      end
    end)
  end

  @doc false
  def __register_child__(sup_name, key, meta)
      when is_atom(sup_name) and is_binary(key) and is_map(meta) do
    %{ets_table: table_name} = __get_config__(sup_name)

    case Group.register(sup_name, key, meta) do
      :ok ->
        # Join module-specific group for per-module counting
        if module = Map.get(meta, :module) do
          [{:capacity_limits, limits}] = :ets.lookup(table_name, :capacity_limits)

          if is_map(limits[:max_children]) and Map.has_key?(limits[:max_children], module) do
            Group.join(sup_name, __module_group_key__(sup_name, module, key), meta)
          end
        end

        :ok

      {:error, :taken} ->
        {:error, :taken}
    end
  end

  @doc false
  def __local_global_members__(sup_name) when is_atom(sup_name) do
    sup_name
    |> Group.local_entries()
    |> Enum.reduce(%{}, fn
      {:registry, _cluster, key, pid, _meta}, acc ->
        if node(pid) == Node.self() and Process.alive?(pid) do
          case Group.lookup(sup_name, key, extract_meta: & &1) do
            {^pid, %DurableServer.GroupMeta{supervisor: ^sup_name} = meta} ->
              Map.put(acc, key, {pid, meta})

            _ ->
              acc
          end
        else
          acc
        end

      _, acc ->
        acc
    end)
  end

  def get_dynamic_supervisor(supervisor) do
    :"#{supervisor}_dynamic"
  end

  @doc false
  def presence_pg_scope(sup_name) when is_atom(sup_name) do
    :"#{sup_name}_durable_server_supervisor_pg_scope"
  end

  @doc false
  def __module_group_prefix__(module) when is_atom(module) do
    "module/#{inspect(module)}/"
  end

  @doc false
  def __module_group_key__(supervisor, module, key)
      when is_atom(supervisor) and is_atom(module) and is_binary(key) do
    bucket_count =
      case Group.get_config(supervisor) do
        %{num_shards: num_shards} when is_integer(num_shards) and num_shards > 0 ->
          max(16, num_shards * 4)

        _ ->
          32
      end

    bucket = :erlang.phash2(key, bucket_count)
    __module_group_prefix__(module) <> Integer.to_string(bucket)
  end

  def get_task_supervisor(supervisor) do
    :"#{supervisor}_task_sup"
  end

  @doc false
  def heartbeat_watchdog_name(supervisor) when is_atom(supervisor) do
    :"#{supervisor}_heartbeat_watchdog"
  end

  @impl Supervisor
  def init(opts) do
    opts =
      Keyword.validate!(opts, [
        :name,
        :prefix,
        :group,
        :backend,
        :heartbeat_backend,
        :object_store,
        :finch,
        :task_supervisor,
        :max_children,
        :max_cpu,
        :max_memory,
        :max_disk,
        :discovery_interval_ms,
        :initial_discovery_delay_ms,
        :discovery_burst_count,
        :discovery_shuffle_batch_size,
        :parallel_restart_batch_size,
        :restart_start_timeout_ms,
        :restart_claim_preferred_fanout,
        :restart_claim_expanded_fanout,
        :restart_claim_gate_expand_after_ms,
        :restart_claim_gate_disable_after_ms,
        :heartbeat_interval_ms,
        :heartbeat_staleness_threshold_ms,
        :heartbeat_future_skew_tolerance_ms,
        :delete_tombstone_delete_request_margin_ms,
        :heartbeat_tracking_mode,
        :heartbeat_reconcile_interval_ms,
        :graceful_shutdown_timeout_ms,
        :graceful_shutdown_total_timeout_ms,
        :graceful_shutdown_concurrency,
        :supervisor_shutdown_timeout_ms,
        :dead_node_threshold_ms,
        :sticky_placement_history_limit,
        :init_info,
        :crash_threshold_count,
        :crash_threshold_window_ms,
        :module_circuit_breaker_count,
        :module_circuit_breaker_window_ms,
        :module_circuit_breaker_cooldown_ms,
        :global_lock_failure_count,
        :global_lock_failure_window_ms,
        :global_lock_failure_cooldown_ms,
        :sticky_placement,
        :default_sticky_placement,
        :heartbeat_meta,
        :placement_region,
        :placement_erpc_timeout_same_region_ms,
        :placement_erpc_timeout_cross_region_ms,
        :max_singleflight_waiters_per_key_module,
        :hibernate_after
      ])

    name = Keyword.fetch!(opts, :name)
    prefix = Keyword.fetch!(opts, :prefix)
    :ok = claim_prefix!(prefix, name)

    # Extract infrastructure options with defaults
    finch = Keyword.get(opts, :finch, DurableServer.Finch)
    task_sup = Keyword.get(opts, :task_supervisor, DurableServer.TaskSupervisor)

    backend_resources = build_backend_resources(opts, finch, task_sup)
    ensure_backends_ready!(backend_resources.ensure_ready_backends)

    storage_backend = backend_resources.storage_backend
    heartbeat_backend = backend_resources.heartbeat_backend
    object_store = backend_resources.object_store

    storage_backend_defaults = StorageBackend.defaults(storage_backend)
    heartbeat_backend_defaults = StorageBackend.defaults(heartbeat_backend)

    discovery_interval_ms =
      extract_backend_tuned_interval!(
        opts,
        :discovery_interval_ms,
        storage_backend_defaults,
        @default_discovery_interval_ms
      )

    initial_discovery_delay_ms =
      extract_initial_discovery_delay_config(opts, @default_initial_discovery_delay_ms)

    discovery_shuffle_batch_size =
      extract_positive_integer!(
        opts,
        :discovery_shuffle_batch_size,
        @default_discovery_shuffle_batch_size
      )

    parallel_restart_batch_size =
      extract_positive_integer!(
        opts,
        :parallel_restart_batch_size,
        @default_parallel_restart_batch_size
      )

    restart_start_timeout_ms =
      extract_positive_integer!(
        opts,
        :restart_start_timeout_ms,
        @default_restart_start_timeout_ms
      )

    restart_claim_preferred_fanout =
      extract_positive_integer!(
        opts,
        :restart_claim_preferred_fanout,
        @default_restart_claim_preferred_fanout
      )

    restart_claim_expanded_fanout =
      extract_positive_integer!(
        opts,
        :restart_claim_expanded_fanout,
        @default_restart_claim_expanded_fanout
      )

    restart_claim_gate_expand_after_ms =
      extract_non_negative_integer!(
        opts,
        :restart_claim_gate_expand_after_ms,
        @default_restart_claim_gate_expand_after_ms
      )

    restart_claim_gate_disable_after_ms =
      extract_non_negative_integer!(
        opts,
        :restart_claim_gate_disable_after_ms,
        @default_restart_claim_gate_disable_after_ms
      )

    if restart_claim_expanded_fanout < restart_claim_preferred_fanout do
      raise ArgumentError,
            "restart_claim_expanded_fanout must be >= restart_claim_preferred_fanout"
    end

    if restart_claim_gate_disable_after_ms < restart_claim_gate_expand_after_ms do
      raise ArgumentError,
            "restart_claim_gate_disable_after_ms must be >= restart_claim_gate_expand_after_ms"
    end

    heartbeat_interval_ms =
      extract_backend_tuned_interval!(
        opts,
        :heartbeat_interval_ms,
        heartbeat_backend_defaults,
        @default_heartbeat_interval_ms
      )

    heartbeat_staleness_threshold_ms =
      extract_positive_integer!(
        opts,
        :heartbeat_staleness_threshold_ms,
        @default_heartbeat_staleness_threshold_ms
      )

    heartbeat_future_skew_tolerance_ms =
      extract_non_negative_integer!(
        opts,
        :heartbeat_future_skew_tolerance_ms,
        @default_heartbeat_future_skew_tolerance_ms
      )

    delete_tombstone_delete_request_margin_ms =
      extract_positive_integer!(
        opts,
        :delete_tombstone_delete_request_margin_ms,
        @default_delete_tombstone_delete_request_margin_ms
      )

    max_heartbeat_interval = div(heartbeat_staleness_threshold_ms, 2)

    if heartbeat_interval_ms > max_heartbeat_interval do
      raise ArgumentError, """
      Invalid heartbeat_interval_ms configuration: #{heartbeat_interval_ms}ms

      heartbeat_interval_ms must be <= #{max_heartbeat_interval}ms (half of heartbeat_staleness_threshold_ms: #{heartbeat_staleness_threshold_ms}ms).

      With the current value, nodes would be considered stale before they even
      have a chance to send their next heartbeat, causing unnecessary failovers.
      """
    end

    heartbeat_tracking_mode =
      extract_heartbeat_tracking_mode_config(opts, heartbeat_backend_defaults)

    heartbeat_reconcile_interval_ms =
      extract_heartbeat_reconcile_interval_config(
        opts,
        heartbeat_backend_defaults,
        heartbeat_tracking_mode
      )

    # Extract and validate capacity limits
    capacity_limits = extract_capacity_limits(opts)

    # Extract and validate sticky placement config
    sticky_placement_config = extract_sticky_placement_config(opts)

    # Extract and validate heartbeat_meta config
    heartbeat_meta = extract_heartbeat_meta_config(opts)
    placement_region = extract_placement_region_config(opts)

    {placement_erpc_timeout_same_region_ms, placement_erpc_timeout_cross_region_ms} =
      extract_placement_erpc_timeout_config(opts)

    max_singleflight_waiters_per_key_module =
      extract_max_singleflight_waiters_per_key_module_config(opts)

    hibernate_after = extract_hibernate_after_config(opts)

    if placement_erpc_timeout_same_region_ms > placement_erpc_timeout_cross_region_ms do
      Logger.warning(
        "placement_erpc_timeout_same_region_ms (#{placement_erpc_timeout_same_region_ms}) is greater than " <>
          "placement_erpc_timeout_cross_region_ms (#{placement_erpc_timeout_cross_region_ms}); this may be unexpected"
      )
    end

    # For DynamicSupervisor, use :infinity or integer (not map)
    max_children =
      case Keyword.get(opts, :max_children, :infinity) do
        val when is_map(val) -> :infinity
        val -> val
      end

    # Start os_mon if resource limits configured
    if capacity_limits[:max_cpu] || capacity_limits[:max_memory] || capacity_limits[:max_disk] do
      case Application.ensure_all_started(:os_mon) do
        {:ok, _} ->
          :ok

        {:error, reason} ->
          Logger.warning("Failed to start os_mon, resource limits disabled: #{inspect(reason)}")
      end
    end

    # create ets table for config and node_ref storage (cleaned up when supervisor dies)
    table_name = ets_table_name(name)
    ^table_name = :ets.new(table_name, [:named_table, :set, :public, read_concurrency: true])

    # generate and store node_ref in ets
    node_ref = System.system_time(:microsecond)
    :ets.insert(table_name, {:node_ref, node_ref})

    # create CircuitBreaker struct and initialize ETS table
    circuit_breaker =
      CircuitBreaker.new(name, %{
        object_store: object_store,
        crash_threshold_count: Keyword.get(opts, :crash_threshold_count, 5),
        crash_threshold_window_ms: Keyword.get(opts, :crash_threshold_window_ms, 60 * 60 * 1000),
        module_circuit_breaker_count: Keyword.get(opts, :module_circuit_breaker_count, 50),
        module_circuit_breaker_window_ms:
          Keyword.get(opts, :module_circuit_breaker_window_ms, 5 * 60 * 1000),
        module_circuit_breaker_cooldown_ms:
          Keyword.get(opts, :module_circuit_breaker_cooldown_ms, 10 * 60 * 1000),
        global_lock_failure_count: Keyword.get(opts, :global_lock_failure_count, 100),
        global_lock_failure_window_ms:
          Keyword.get(opts, :global_lock_failure_window_ms, 30 * 1000),
        global_lock_failure_cooldown_ms:
          Keyword.get(opts, :global_lock_failure_cooldown_ms, 60 * 1000)
      })

    # store configuration in ETS for child processes to access
    config = %{
      name: name,
      prefix: prefix,
      storage_backend: storage_backend,
      heartbeat_backend: heartbeat_backend,
      object_store: object_store,
      discovery_interval_ms: discovery_interval_ms,
      initial_discovery_delay_ms: initial_discovery_delay_ms,
      discovery_burst_count: Keyword.get(opts, :discovery_burst_count, 3),
      discovery_shuffle_batch_size: discovery_shuffle_batch_size,
      parallel_restart_batch_size: parallel_restart_batch_size,
      restart_start_timeout_ms: restart_start_timeout_ms,
      restart_claim_preferred_fanout: restart_claim_preferred_fanout,
      restart_claim_expanded_fanout: restart_claim_expanded_fanout,
      restart_claim_gate_expand_after_ms: restart_claim_gate_expand_after_ms,
      restart_claim_gate_disable_after_ms: restart_claim_gate_disable_after_ms,
      heartbeat_interval_ms: heartbeat_interval_ms,
      heartbeat_staleness_threshold_ms: heartbeat_staleness_threshold_ms,
      heartbeat_future_skew_tolerance_ms: heartbeat_future_skew_tolerance_ms,
      delete_tombstone_delete_request_margin_ms: delete_tombstone_delete_request_margin_ms,
      heartbeat_tracking_mode: heartbeat_tracking_mode,
      heartbeat_reconcile_interval_ms: heartbeat_reconcile_interval_ms,
      graceful_shutdown_timeout_ms: Keyword.get(opts, :graceful_shutdown_timeout_ms, 30_000),
      graceful_shutdown_total_timeout_ms:
        Keyword.get(opts, :graceful_shutdown_total_timeout_ms, 55_000),
      graceful_shutdown_concurrency: Keyword.get(opts, :graceful_shutdown_concurrency, 50),
      supervisor_shutdown_timeout_ms: Keyword.get(opts, :supervisor_shutdown_timeout_ms, 60_000),
      dead_node_threshold_ms: Keyword.get(opts, :dead_node_threshold_ms, 5 * 60 * 1000),
      sticky_placement_history_limit: Keyword.get(opts, :sticky_placement_history_limit, 5),
      init_info: Keyword.get(opts, :init_info, %{}),
      placement_region: placement_region,
      placement_erpc_timeout_same_region_ms: placement_erpc_timeout_same_region_ms,
      placement_erpc_timeout_cross_region_ms: placement_erpc_timeout_cross_region_ms,
      max_singleflight_waiters_per_key_module: max_singleflight_waiters_per_key_module,
      hibernate_after: hibernate_after,
      circuit_breaker: circuit_breaker,
      ets_table: table_name
    }

    warn_on_shutdown_timeout_mismatch(config, backend_resources)

    logged_config =
      config
      |> Map.drop([
        :storage_backend,
        :heartbeat_backend,
        :object_store,
        :circuit_breaker,
        :init_info
      ])
      |> Map.put(:storage_backend, config.storage_backend.adapter)
      |> Map.put(:heartbeat_backend, config.heartbeat_backend.adapter)

    Logger.info("starting #{inspect(name)}: #{inspect(logged_config)}")

    :ets.insert(table_name, {:config, config})
    :ets.insert(table_name, {:capacity_limits, capacity_limits})
    :ets.insert(table_name, {:capacity_count_total, 0})
    :ets.insert(table_name, {:sticky_placement_config, sticky_placement_config})

    :ets.insert(
      table_name,
      {:resource_metrics, {_cpu = nil, _memory = nil, _disk = nil, _ts = nil}}
    )

    dynamic_sup_name = get_dynamic_supervisor(name)
    task_sup_name = get_task_supervisor(name)
    heartbeat_watchdog_name = heartbeat_watchdog_name(name)

    shutdown_timeout = config.supervisor_shutdown_timeout_ms
    presence_scope = presence_pg_scope(name)

    group_opts =
      opts
      |> Keyword.get(:group, [])
      |> Keyword.take([:log])
      |> Keyword.merge(
        name: name,
        extract_meta: {DurableServer, :extract_user_meta, []},
        resolve_registry_conflict: {DurableServer.GroupConflictResolver, :resolve, []}
      )

    children =
      backend_resources.managed_children ++
        [
          %{id: presence_scope, start: {:pg, :start_link, [presence_scope]}},
          {Group, group_opts},
          {Registry, keys: :unique, name: ensure_started_singleflight_registry_name(name)},
          {Registry,
           keys: :duplicate, name: ensure_started_singleflight_waiters_registry_name(name)},
          {SingleflightGuard, supervisor_name: name},
          {Task.Supervisor, name: task_sup_name},
          {DynamicSupervisor,
           name: dynamic_sup_name,
           strategy: :one_for_one,
           max_children: max_children,
           max_restarts: 1000,
           max_seconds: 5},
          {DurableServer.HeartbeatWatchdog, name: heartbeat_watchdog_name, supervisor_name: name},
          Supervisor.child_spec(
            {LifecycleManager,
             supervisor_name: name,
             task_supervisor: task_sup_name,
             heartbeat_watchdog: heartbeat_watchdog_name,
             object_store: object_store,
             storage_backend: storage_backend,
             heartbeat_backend: heartbeat_backend,
             config: config,
             circuit_breaker: circuit_breaker,
             capacity_limits: capacity_limits,
             heartbeat_meta: heartbeat_meta},
            shutdown: shutdown_timeout
          ),
          Supervisor.child_spec(
            {Terminator, supervisor_name: name, config: config},
            shutdown: shutdown_timeout
          )
        ]

    Supervisor.init(children, strategy: :one_for_all)
  end

  defp ensure_backends_ready!(backends) do
    Enum.each(backends, fn %StorageBackend{adapter: adapter} = backend ->
      case StorageBackend.ensure_ready(backend) do
        :ok ->
          :ok

        {:error, reason} ->
          exit({:backend_unavailable, adapter, reason})

        other ->
          raise ArgumentError,
                "#{inspect(adapter)}.ensure_ready/1 returned invalid result: #{inspect(other)}"
      end
    end)
  end

  @doc false
  def __supervisor_presence_group__(sup_name) when is_atom(sup_name) do
    {__MODULE__, :presence, sup_name}
  end

  defp supervisor_presence_nodes(sup_name) when is_atom(sup_name) do
    :pg.get_members(presence_pg_scope(sup_name), __supervisor_presence_group__(sup_name))
    |> Enum.map(&node/1)
    |> Enum.uniq()
  rescue
    _ -> []
  end

  defp fetch_global_members_from_node(node_name, sup_name)
       when is_atom(node_name) and is_atom(sup_name) do
    if node_name == Node.self() do
      __local_global_members__(sup_name)
    else
      try do
        safe_erpc_call(node_name, __MODULE__, :__local_global_members__, [sup_name])
      rescue
        _ -> %{}
      catch
        _, _ -> %{}
      end
    end
  end

  @doc false
  def safe_erpc_call(node, mod, func, args, timeout \\ 5_000) do
    :erpc.call(node, __MODULE__, :__safe_apply__, [mod, func, args], timeout)
  catch
    # __safe_apply__ raises {:erpc, :noconnection} when the remote node is stopping,
    # but erpc wraps remote exceptions as {:exception, reason, stacktrace}.
    # Re-raise as the native erpc error so callers' catch patterns match.
    :error, {:exception, {:erpc, :noconnection}, _stacktrace} ->
      :erlang.error({:erpc, :noconnection})

    # Remote placement readiness failures intentionally use throw({:error, :not_ready}).
    # Across erpc this comes back as a remote nocatch wrapper, so restore the
    # original throw locally for callers that already catch :throw.
    kind, {:exception, {:nocatch, {:error, :not_ready}}, _stacktrace}
    when kind in [:error, :exit] ->
      throw({:error, :not_ready})

    :exit, {:nocatch, {:error, :not_ready}} ->
      throw({:error, :not_ready})
  end

  defp report_placement_diagnostic(supervisor_name, key) do
    LifecycleManager.report_diagnostic(supervisor_name, key)
  rescue
    _ -> :ok
  end

  @doc false
  def __safe_apply__(mod, func, args) do
    case :init.get_status() do
      {:stopping, _} -> :erlang.error({:erpc, :noconnection})
      _ -> apply(mod, func, args)
    end
  end

  @doc false
  def __get_config__(supervisor_name) do
    table_name = ets_table_name(supervisor_name)

    case :ets.lookup(table_name, :config) do
      [{:config, config}] ->
        config

      [] ->
        raise "DurableServer.Supervisor ets table not found for #{inspect(supervisor_name)}. Make sure the supervisor is started."
    end
  end

  # The supervisor process owns the table, so it is absent while the supervisor
  # starts, after it exits, and until it restarts. `:ets.lookup/2` raises
  # ArgumentError only for a missing table.
  defp fetch_config(supervisor_name) do
    case :ets.lookup(ets_table_name(supervisor_name), :config) do
      [{:config, config}] -> {:ok, config}
      [] -> {:error, :supervisor_unavailable}
    end
  rescue
    ArgumentError -> {:error, :supervisor_unavailable}
  end

  @doc false
  def __ets_table_name__(supervisor_name) do
    ets_table_name(supervisor_name)
  end

  defp ets_table_name(supervisor_name) do
    :"durable_supervisor_#{supervisor_name}"
  end

  defp build_backend_resources(opts, finch, task_sup) do
    storage_spec =
      if Keyword.has_key?(opts, :backend) do
        Keyword.fetch!(opts, :backend)
      else
        {DurableServer.Backends.ObjectStore, Keyword.fetch!(opts, :object_store)}
      end

    storage_resource = init_backend_resource(storage_spec, finch, task_sup, :storage_backend)

    heartbeat_resource =
      case Keyword.fetch(opts, :heartbeat_backend) do
        {:ok, heartbeat_spec} ->
          init_backend_resource(heartbeat_spec, finch, task_sup, :heartbeat_backend)

        :error ->
          maybe_auto_derive_heartbeat_backend(storage_resource, finch, task_sup)
      end

    heartbeat_resource = heartbeat_resource || storage_resource

    managed_children =
      if heartbeat_resource === storage_resource do
        storage_resource.managed_children
      else
        storage_resource.managed_children ++ heartbeat_resource.managed_children
      end

    %{
      storage_backend: storage_resource.backend,
      heartbeat_backend: heartbeat_resource.backend,
      object_store: maybe_extract_object_store(storage_resource.backend),
      managed_children: managed_children,
      ensure_ready_backends:
        [storage_resource, heartbeat_resource]
        |> Enum.reject(& &1.managed?)
        |> Enum.map(& &1.backend)
        |> Enum.uniq()
    }
  end

  defp warn_on_shutdown_timeout_mismatch(config, backend_resources) do
    supervisor_timeout = config.supervisor_shutdown_timeout_ms
    graceful_total_timeout = config.graceful_shutdown_total_timeout_ms

    if supervisor_timeout < graceful_total_timeout do
      Logger.warning(
        "supervisor_shutdown_timeout_ms (#{supervisor_timeout}) is less than " <>
          "graceful_shutdown_total_timeout_ms (#{graceful_total_timeout}); the parent supervisor " <>
          "may cut off DurableServer shutdown before Terminator finishes draining children"
      )
    end

    backend_resources.managed_children
    |> Enum.each(fn
      {ekv_mod, ekv_opts} when is_atom(ekv_mod) and is_list(ekv_opts) ->
        case Keyword.get(ekv_opts, :shutdown_barrier) do
          timeout when is_integer(timeout) and timeout >= 0 ->
            required_timeout = timeout + 1_000
            ekv_name = Keyword.get(ekv_opts, :name, ekv_mod)

            if supervisor_timeout < required_timeout do
              Logger.warning(
                "supervisor_shutdown_timeout_ms (#{supervisor_timeout}) is less than managed EKV " <>
                  "shutdown requirement for #{inspect(ekv_name)} (shutdown_barrier=#{timeout}, " <>
                  "required child shutdown=#{required_timeout}); the parent supervisor may cut off " <>
                  "EKV coordinated shutdown early"
              )
            end

          _ ->
            :ok
        end

      _ ->
        :ok
    end)
  end

  defp init_backend_resource(%StorageBackend{} = backend, _finch, _task_sup, _role) do
    %{
      backend: backend,
      managed_children: [],
      managed?: false,
      managed_ekv_child_opts: nil
    }
  end

  defp init_backend_resource({DurableServer.Backends.EKVStore, raw_opts}, _finch, task_sup, role) do
    raw_opts = normalize_backend_opts(raw_opts)
    managed? = managed_ekv_backend?(raw_opts)

    if not managed? do
      validate_external_ekv_backend_opts!(raw_opts, role)
    end

    backend_opts = prepare_ekv_backend_init_opts(raw_opts, task_sup)
    backend = init_backend!(DurableServer.Backends.EKVStore, backend_opts)

    managed_children =
      if managed? do
        [build_managed_ekv_child_spec(raw_opts)]
      else
        []
      end

    %{
      backend: backend,
      managed_children: managed_children,
      managed?: managed?,
      managed_ekv_child_opts: if(managed?, do: managed_ekv_child_opts(raw_opts), else: nil)
    }
  end

  defp init_backend_resource(spec, finch, task_sup, _role) do
    %{
      backend: init_backend_spec(spec, finch, task_sup),
      managed_children: [],
      managed?: false,
      managed_ekv_child_opts: nil
    }
  end

  defp maybe_auto_derive_heartbeat_backend(
         %{
           managed?: true,
           backend: %StorageBackend{adapter: DurableServer.Backends.EKVStore, state: state},
           managed_ekv_child_opts: managed_child_opts
         },
         _finch,
         task_sup
       )
       when is_list(managed_child_opts) do
    case Keyword.fetch(managed_child_opts, :data_dir) do
      {:ok, data_dir} ->
        base_name = Keyword.fetch!(managed_child_opts, :name)
        heartbeat_name = :"#{base_name}_heartbeats"

        heartbeat_child_opts =
          managed_child_opts
          |> Keyword.put(:name, heartbeat_name)
          |> Keyword.put(:data_dir, Path.join(data_dir, "heartbeats"))
          |> Keyword.put(:shards, 1)

        heartbeat_backend_opts =
          state
          |> Map.take(@ekv_backend_option_keys)
          |> Map.to_list()
          |> Keyword.put(:name, heartbeat_name)
          |> Keyword.put_new(:task_supervisor, task_sup)

        %{
          backend: init_backend!(DurableServer.Backends.EKVStore, heartbeat_backend_opts),
          managed_children: [{state.ekv_mod, heartbeat_child_opts}],
          managed?: true,
          managed_ekv_child_opts: heartbeat_child_opts
        }

      :error ->
        nil
    end
  end

  defp maybe_auto_derive_heartbeat_backend(_resource, _finch, _task_sup), do: nil

  defp managed_ekv_backend?(raw_opts) do
    case Keyword.get(raw_opts, :start) do
      false -> false
      true -> true
      nil -> raw_opts |> ekv_startup_opts() |> Kernel.!=([])
    end
  end

  defp validate_external_ekv_backend_opts!(raw_opts, role) do
    case ekv_startup_opts(raw_opts) do
      [] ->
        :ok

      startup_opts ->
        raise ArgumentError,
              "#{inspect(role)} with EKVStore and start: false cannot include managed EKV startup opts: " <>
                "#{inspect(Keyword.keys(startup_opts))}"
    end
  end

  defp prepare_ekv_backend_init_opts(raw_opts, task_sup) do
    raw_opts
    |> Keyword.take(@ekv_backend_option_keys)
    |> Keyword.put_new(:task_supervisor, task_sup)
  end

  defp build_managed_ekv_child_spec(raw_opts) do
    ekv_mod =
      raw_opts
      |> Keyword.get(:ekv_mod, :"Elixir.EKV")

    {ekv_mod, managed_ekv_child_opts(raw_opts)}
  end

  defp managed_ekv_child_opts(raw_opts) do
    raw_opts
    |> Keyword.drop(@ekv_backend_non_name_option_keys ++ @ekv_control_option_keys)
  end

  defp ekv_startup_opts(raw_opts) do
    raw_opts
    |> Keyword.drop(@ekv_backend_option_keys ++ @ekv_control_option_keys)
  end

  defp init_backend_spec(%StorageBackend{} = backend, _finch, _task_sup), do: backend

  defp init_backend_spec({adapter, raw_opts}, finch, task_sup) when is_atom(adapter) do
    raw_opts = prepare_backend_init_opts(adapter, raw_opts, finch, task_sup)
    init_backend!(adapter, raw_opts)
  end

  defp init_backend_spec(_spec, _finch, _task_sup) do
    raise ArgumentError,
          "invalid :backend option. Expected {BackendModule, opts} or %DurableServer.StorageBackend{}"
  end

  defp prepare_backend_init_opts(
         DurableServer.Backends.ObjectStore,
         %ObjectStore{} = store,
         _finch,
         _task_sup
       ) do
    store
  end

  defp prepare_backend_init_opts(DurableServer.Backends.ObjectStore, raw_opts, finch, task_sup) do
    raw_opts
    |> normalize_backend_opts()
    |> Keyword.put_new(:finch, finch)
    |> Keyword.put_new(:task_supervisor, task_sup)
  end

  defp prepare_backend_init_opts(DurableServer.Backends.EKVStore, raw_opts, _finch, task_sup) do
    raw_opts
    |> normalize_backend_opts()
    |> Keyword.put_new(:task_supervisor, task_sup)
  end

  defp prepare_backend_init_opts(DurableServer.Backends.MirrorStore, raw_opts, finch, task_sup) do
    migration_opts = normalize_backend_opts(raw_opts)

    primary =
      migration_opts |> Keyword.fetch!(:primary) |> init_backend_spec(finch, task_sup)

    secondary =
      migration_opts |> Keyword.fetch!(:secondary) |> init_backend_spec(finch, task_sup)

    migration_opts
    |> Keyword.put(:primary, primary)
    |> Keyword.put(:secondary, secondary)
  end

  defp prepare_backend_init_opts(_adapter, raw_opts, _finch, _task_sup), do: raw_opts

  defp init_backend!(adapter, raw_opts) when is_atom(adapter) do
    case StorageBackend.init_backend(adapter, raw_opts) do
      {:ok, %StorageBackend{} = backend} ->
        backend

      {:error, _reason} ->
        raise ArgumentError, "failed to initialize backend #{inspect(adapter)}"
    end
  end

  defp normalize_backend_opts(opts) when is_list(opts), do: opts
  defp normalize_backend_opts(opts) when is_map(opts), do: Map.to_list(opts)

  defp normalize_backend_opts(_other) do
    raise ArgumentError, "expected backend options as keyword or map"
  end

  defp maybe_extract_object_store(%StorageBackend{
         adapter: DurableServer.Backends.ObjectStore,
         state: %ObjectStore{} = store
       }) do
    store
  end

  defp maybe_extract_object_store(_), do: nil

  defp ensure_started_singleflight_registry_name(supervisor_name) do
    :"durable_sf_owner_#{supervisor_name}"
  end

  defp ensure_started_singleflight_waiters_registry_name(supervisor_name) do
    :"durable_sf_waiters_#{supervisor_name}"
  end

  defp extract_capacity_limits(opts) do
    limits = %{}

    # Handle max_children - can be :infinity, integer, or map
    case Keyword.get(opts, :max_children) do
      nil ->
        limits

      :infinity ->
        limits

      limit when is_integer(limit) and limit > 0 ->
        Map.put(limits, :max_children, %{total: limit})

      limit when is_integer(limit) ->
        raise ArgumentError, "max_children must be a positive integer, got: #{inspect(limit)}"

      limit_map when is_map(limit_map) ->
        validate_max_children_map!(limit_map)
        Map.put(limits, :max_children, limit_map)

      other ->
        raise ArgumentError,
              "max_children must be :infinity, integer, or map (%{:total => 123, MyModule => 456}), got: #{inspect(other)}"
    end
    |> maybe_add_cpu_limit(opts[:max_cpu])
    |> maybe_add_limit(:max_memory, opts[:max_memory])
    |> maybe_add_disk_limit(opts[:max_disk])
  end

  defp maybe_add_cpu_limit(limits, nil), do: limits

  defp maybe_add_cpu_limit(limits, value) when is_integer(value) and value > 0 do
    Map.put(limits, :max_cpu, value)
  end

  defp maybe_add_cpu_limit(_limits, value) do
    raise ArgumentError,
          "max_cpu must be a positive integer, got: #{inspect(value)}"
  end

  defp maybe_add_disk_limit(limits, nil), do: limits

  defp maybe_add_disk_limit(limits, {percent, mount_point})
       when is_integer(percent) and percent > 0 and percent <= 100 and is_binary(mount_point) do
    Map.put(limits, :max_disk, %{percent: percent, mount_point: mount_point})
  end

  defp maybe_add_disk_limit(_limits, value) do
    raise ArgumentError,
          "max_disk must be a tuple {percent, mount_point} where percent is 1-100 and mount_point is a string, got: #{inspect(value)}"
  end

  defp validate_max_children_map!(max_children) when is_map(max_children) do
    Enum.each(max_children, fn
      {:total, val} when is_integer(val) and val > 0 ->
        :ok

      {mod, val} when is_atom(mod) and mod != :total and is_integer(val) and val >= 0 ->
        :ok

      other ->
        raise ArgumentError, "Invalid max_children entry: #{inspect(other)}"
    end)
  end

  defp maybe_add_limit(limits, _key, nil), do: limits

  defp maybe_add_limit(limits, key, value)
       when is_integer(value) and value > 0 and value <= 100 do
    Map.put(limits, key, value)
  end

  defp maybe_add_limit(_limits, key, value) do
    raise ArgumentError, "#{key} must be an integer between 1 and 100, got: #{inspect(value)}"
  end

  defp extract_sticky_placement_config(opts) do
    sticky_placement = Keyword.get(opts, :sticky_placement, %{})
    default_sticky = Keyword.get(opts, :default_sticky_placement)

    validate_sticky_placement_config!(sticky_placement)

    if default_sticky do
      validate_sticky_placement_entry!(:default, default_sticky)
    end

    %{
      per_module: sticky_placement,
      default: default_sticky
    }
  end

  defp validate_sticky_placement_config!(config) when is_map(config) do
    Enum.each(config, fn {module, placement_config} ->
      validate_sticky_placement_entry!(module, placement_config)
    end)
  end

  defp validate_sticky_placement_entry!(module, config) do
    case config do
      list when is_list(list) ->
        validate_keyword_sticky_placement!(module, list)

      other ->
        raise ArgumentError,
              "sticky_placement for #{inspect(module)} must be a keyword list like [FLY_MACHINE_ID: 10_000, FLY_REGION: 20_000], got: #{inspect(other)}"
    end
  end

  defp validate_keyword_sticky_placement!(module, list) do
    unless Keyword.keyword?(list) do
      raise ArgumentError,
            "sticky_placement for #{inspect(module)} must be a keyword list with env vars and delays, got: #{inspect(list)}"
    end

    Enum.each(list, fn {env_var_atom, delay} ->
      # Validate delay
      unless is_integer(delay) and delay >= 0 do
        raise ArgumentError,
              "sticky_placement delays for #{inspect(module)} must be non-negative integers, got: #{inspect(delay)} for #{inspect(env_var_atom)}"
      end

      # Validate env var (convert atom to string and check)
      env_var_str = Atom.to_string(env_var_atom)

      unless env_var_atom == :any or String.match?(env_var_str, ~r/^[A-Z][A-Z0-9_]*$/) do
        raise ArgumentError,
              "sticky_placement env var for #{inspect(module)} should be an uppercase env var like FLY_MACHINE_ID or :any, got: #{inspect(env_var_atom)}"
      end
    end)
  end

  defp extract_heartbeat_meta_config(opts) do
    case Keyword.get(opts, :heartbeat_meta) do
      nil ->
        %{}

      %{} = map ->
        map

      func when is_function(func, 0) ->
        # Validate that the function returns a map at config time
        case func.() do
          %{} = _map ->
            func

          other ->
            raise ArgumentError,
                  "heartbeat_meta function must return a map, got: #{inspect(other)}"
        end

      other ->
        raise ArgumentError,
              "heartbeat_meta must be a map or a zero-arity function returning a map, got: #{inspect(other)}"
    end
  end

  defp extract_placement_region_config(opts) do
    case Keyword.fetch(opts, :placement_region) do
      {:ok, nil} ->
        nil

      {:ok, region} when is_binary(region) ->
        region = String.trim(region)

        if region == "" do
          raise ArgumentError, "placement_region must be a non-empty string when provided"
        else
          region
        end

      {:ok, other} ->
        raise ArgumentError,
              "placement_region must be a string when provided, got: #{inspect(other)}"

      :error ->
        nil
    end
  end

  defp extract_backend_tuned_interval!(opts, key, backend_defaults, fallback_default)
       when is_list(opts) and is_atom(key) and is_map(backend_defaults) and
              is_integer(fallback_default) and fallback_default > 0 do
    default =
      case Map.get(backend_defaults, key) do
        value when is_integer(value) and value > 0 -> value
        _ -> fallback_default
      end

    extract_positive_timeout!(opts, key, default)
  end

  defp extract_heartbeat_tracking_mode_config(opts, backend_defaults)
       when is_list(opts) and is_map(backend_defaults) do
    default_mode =
      case Map.get(
             backend_defaults,
             :heartbeat_tracking_mode,
             @default_heartbeat_tracking_mode
           ) do
        mode when mode in [:poll, :subscribe] ->
          mode

        _ ->
          @default_heartbeat_tracking_mode
      end

    case Keyword.get(opts, :heartbeat_tracking_mode, default_mode) do
      mode when mode in [:poll, :subscribe] ->
        mode

      other ->
        raise ArgumentError,
              "heartbeat_tracking_mode must be :poll or :subscribe, got: #{inspect(other)}"
    end
  end

  defp extract_heartbeat_reconcile_interval_config(
         opts,
         backend_defaults,
         heartbeat_tracking_mode
       )
       when is_list(opts) and is_map(backend_defaults) and
              heartbeat_tracking_mode in [:poll, :subscribe] do
    fallback_default =
      if heartbeat_tracking_mode == :subscribe do
        30_000
      else
        @default_heartbeat_reconcile_interval_ms
      end

    default =
      case Map.get(backend_defaults, :heartbeat_reconcile_interval_ms, fallback_default) do
        value when is_integer(value) and value > 0 -> value
        _ -> fallback_default
      end

    extract_positive_timeout!(opts, :heartbeat_reconcile_interval_ms, default)
  end

  defp extract_placement_erpc_timeout_config(opts) do
    same_region_timeout_ms =
      extract_positive_timeout!(
        opts,
        :placement_erpc_timeout_same_region_ms,
        @placement_erpc_timeout_same_region_ms
      )

    cross_region_timeout_ms =
      extract_positive_timeout!(
        opts,
        :placement_erpc_timeout_cross_region_ms,
        @placement_erpc_timeout_cross_region_ms
      )

    {same_region_timeout_ms, cross_region_timeout_ms}
  end

  defp extract_hibernate_after_config(opts) do
    case Keyword.get(opts, :hibernate_after) do
      nil ->
        nil

      ms when is_integer(ms) and ms > 0 ->
        ms

      %{} = per_module ->
        Enum.each(per_module, fn
          {key, ms} when is_atom(key) and is_integer(ms) and ms > 0 ->
            :ok

          entry ->
            raise ArgumentError,
                  "hibernate_after map entries must be Module (or :default) => positive integer, got: #{inspect(entry)}"
        end)

        per_module

      other ->
        raise ArgumentError,
              "hibernate_after must be a positive integer or a map of Module => positive integer, got: #{inspect(other)}"
    end
  end

  @doc false
  # The hibernate_after a supervisor's config gives `module`, or nil.
  def hibernate_after_for(%{hibernate_after: ms}, _module) when is_integer(ms), do: ms

  def hibernate_after_for(%{hibernate_after: %{} = per_module}, module),
    do: Map.get(per_module, module, Map.get(per_module, :default))

  def hibernate_after_for(_config, _module), do: nil

  defp extract_max_singleflight_waiters_per_key_module_config(opts) do
    case Keyword.fetch(opts, :max_singleflight_waiters_per_key_module) do
      :error ->
        @default_max_singleflight_waiters_per_key_module

      {:ok, nil} ->
        nil

      {:ok, max_waiters} when is_integer(max_waiters) and max_waiters > 0 ->
        max_waiters

      {:ok, other} ->
        raise ArgumentError,
              "max_singleflight_waiters_per_key_module must be a positive integer when provided, got: #{inspect(other)}"
    end
  end

  defp extract_initial_discovery_delay_config(opts, default) when is_list(opts) do
    case Keyword.get(opts, :initial_discovery_delay_ms, default) do
      timeout when is_integer(timeout) and timeout >= 0 ->
        timeout

      {min_timeout, max_timeout}
      when is_integer(min_timeout) and min_timeout >= 0 and is_integer(max_timeout) and
             max_timeout >= min_timeout ->
        {min_timeout, max_timeout}

      other ->
        raise ArgumentError,
              "initial_discovery_delay_ms must be a non-negative integer or {min_ms, max_ms} tuple, got: #{inspect(other)}"
    end
  end

  defp extract_positive_integer!(opts, key, default) when is_list(opts) and is_atom(key) do
    case Keyword.get(opts, key, default) do
      value when is_integer(value) and value > 0 ->
        value

      other ->
        raise ArgumentError, "#{key} must be a positive integer, got: #{inspect(other)}"
    end
  end

  defp extract_non_negative_integer!(opts, key, default) when is_list(opts) and is_atom(key) do
    case Keyword.get(opts, key, default) do
      value when is_integer(value) and value >= 0 ->
        value

      other ->
        raise ArgumentError, "#{key} must be a non-negative integer, got: #{inspect(other)}"
    end
  end

  defp extract_positive_timeout!(opts, key, default) when is_list(opts) and is_atom(key) do
    case Keyword.get(opts, key, default) do
      timeout when is_integer(timeout) and timeout > 0 ->
        timeout

      other ->
        raise ArgumentError,
              "#{key} must be a positive integer (milliseconds), got: #{inspect(other)}"
    end
  end

  @doc false
  def __get_sticky_placement_for_module__(supervisor_name, module)
      when is_atom(supervisor_name) and is_atom(module) do
    table_name = ets_table_name(supervisor_name)

    [{:sticky_placement_config, %{per_module: per_module, default: default}}] =
      :ets.lookup(table_name, :sticky_placement_config)

    case Map.get(per_module, module) do
      nil -> default
      config -> config
    end
  end

  @doc false
  def collect_sticky_placement_env_vars(supervisor_name) when is_atom(supervisor_name) do
    table_name = ets_table_name(supervisor_name)

    [{:sticky_placement_config, %{per_module: per_module, default: default}}] =
      :ets.lookup(table_name, :sticky_placement_config)

    # Collect all env vars from all module configs
    all_configs = Map.values(per_module) ++ if(default, do: [default], else: [])

    all_configs
    |> Enum.flat_map(fn list ->
      Enum.map(list, fn {env_var_atom, _delay} ->
        if env_var_atom == :any, do: :any, else: Atom.to_string(env_var_atom)
      end)
    end)
    |> Enum.reject(&(&1 == :any))
    |> Enum.uniq()
  end
end
