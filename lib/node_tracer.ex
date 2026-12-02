defmodule NodeTracer do
  use GenServer

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(_opts) do
    :ok = :net_kernel.monitor_nodes(true, node_type: :all)
    {:ok, %{}}
  end

  @impl true
  def handle_info({event, remote_node}, state)
      when event in [:nodeup, :nodedown] and is_atom(remote_node) do
    EventForwarder.forward(%{
      event: event,
      node: node(),
      remote_node: remote_node,
      occurred_at: System.system_time(:millisecond)
    })

    {:noreply, state}
  end

  # just ignore any other messages that are not nodeup/nodedown events
  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, _state) do
    :net_kernel.monitor_nodes(false)
    :ok
  end
end
