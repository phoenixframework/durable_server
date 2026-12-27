defmodule DurableServer.Meter.System do
  @moduledoc """
  The default `DurableServer.Meter`, which reads the operating system through `:os_mon`.

  CPU is the 1-minute load average per core. Memory counts reclaimable memory as free.
  """

  @behaviour DurableServer.Meter

  require Logger

  @impl true
  def init(opts), do: opts

  @impl true
  def measure(state) do
    {%{cpu: cpu_percent(), memory: memory_percent()}, state}
  end

  defp cpu_percent do
    avg1 = :cpu_sup.avg1()
    num_cores = :erlang.system_info(:logical_processors_available)
    Float.round(avg1 / (num_cores * 256) * 100, 1)
  rescue
    error ->
      Logger.warning("Failed to get CPU usage: #{inspect(error)}")
      0.0
  end

  defp memory_percent do
    data = :memsup.get_system_memory_data()
    total = Keyword.fetch!(data, :total_memory)

    available =
      Keyword.get(data, :available_memory) ||
        Keyword.fetch!(data, :free_memory) + Keyword.get(data, :cached_memory, 0)

    used = total - available
    Float.round(used / total * 100, 1)
  rescue
    error ->
      Logger.warning("Failed to get memory usage: #{inspect(error)}")
      0.0
  end
end
