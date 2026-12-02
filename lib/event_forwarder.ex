defmodule EventForwarder do
  @moduledoc """
  Delivers normalized events from this BEAM instance to the configured collector.

  Events are sent as `{:beam_probe_event, event}` to the registered collector
  process. If the collector is unavailable, the forwarder keeps events in a
  bounded in-memory queue and retries the connection. When the queue is full,
  it drops new events and logs a warning. The queue is lost if this process or
  the BEAM instance stops, and delivery is best-effort: the collector does not
  acknowledge individual events.

  The collector node, registered process name, retry interval, and queue limit
  are configured under `:iasc_beam_probe, EventForwarder` in the application
  config.
  """

  use GenServer
  require Logger

  @default_retry_interval 1_000
  @default_max_queue_size 10_000
  @default_rpc_timeout 500

  @doc """
  Starts the forwarder.

  Options passed here override the corresponding application configuration.
  """
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    config =
      :iasc_beam_probe
      |> Application.get_env(__MODULE__, [])
      |> Keyword.merge(opts)

    observer_node = Keyword.get(config, :observer_node)
    observer_name = Keyword.get(config, :observer_name, :beam_probe_collector)
    retry_interval = positive_integer!(config, :retry_interval, @default_retry_interval)
    max_queue_size = positive_integer!(config, :max_queue_size, @default_max_queue_size)
    rpc_timeout = positive_integer!(config, :rpc_timeout, @default_rpc_timeout)

    unless is_nil(observer_node) or is_atom(observer_node) do
      raise ArgumentError, "observer_node must be an atom or nil"
    end

    unless is_atom(observer_name) do
      raise ArgumentError, "observer_name must be an atom"
    end

    {:ok,
     %{
       observer_node: observer_node,
       observer_name: observer_name,
       retry_interval: retry_interval,
       max_queue_size: max_queue_size,
       rpc_timeout: rpc_timeout,
       queue: :queue.new(),
       retry_ref: nil,
       observer_pid: nil,
       monitor_ref: nil,
       dropped_count: 0,
       availability: :unknown
     }, {:continue, :connect}}
  end

  @impl true
  def handle_cast({:forward, event}, state) do
    case state.observer_pid do
      nil ->
        {:noreply, enqueue(event, state)}

      observer_pid ->
        send(observer_pid, {:beam_probe_event, event})
        {:noreply, state}
    end
  end

  @impl true
  def handle_continue(:connect, state) do
    case resolve_observer(state) do
      {:ok, observer_pid} ->
        {:noreply, monitor_observer(state, observer_pid)}

      {:error, reason} ->
        {:noreply, mark_unavailable(state, reason)}
    end
  end

  @impl true
  def handle_call(:stats, _from, state) do
    {:reply,
     %{
       queued: :queue.len(state.queue),
       dropped: state.dropped_count,
       availability: state.availability
     }, state}
  end

  @impl true
  def handle_info(:retry, state) do
    state = %{state | retry_ref: nil}

    state =
      case resolve_observer(state) do
        {:ok, observer_pid} ->
          state
          |> monitor_observer(observer_pid)
          |> flush_queue()

        {:error, reason} ->
          mark_unavailable(state, reason)
      end

    {:noreply, maybe_schedule_retry(state)}
  end

  @impl true
  def handle_info(
        {:DOWN, monitor_ref, :process, observer_pid, reason},
        %{monitor_ref: monitor_ref, observer_pid: observer_pid} = state
      ) do
    state = %{state | observer_pid: nil, monitor_ref: nil}
    {:noreply, mark_unavailable(state, {:observer_down, reason})}
  end

  def handle_info(_message, state), do: {:noreply, state}

  defp resolve_observer(%{observer_node: nil}), do: {:error, :observer_node_not_configured}

  defp resolve_observer(state) do
    if state.observer_node == node() do
      resolve_local_observer(state.observer_name)
    else
      resolve_remote_observer(state)
    end
  end

  defp resolve_local_observer(observer_name) do
    case Process.whereis(observer_name) do
      nil -> {:error, :observer_not_registered}
      pid -> {:ok, pid}
    end
  end

  defp resolve_remote_observer(%{observer_node: observer_node} = state) do
    if Node.alive?() and Node.connect(observer_node) do
      case :rpc.call(
             observer_node,
             :erlang,
             :whereis,
             [state.observer_name],
             state.rpc_timeout
           ) do
        pid when is_pid(pid) -> {:ok, pid}
        :undefined -> {:error, :observer_not_registered}
        {:badrpc, reason} -> {:error, {:observer_lookup_failed, reason}}
      end
    else
      {:error, :observer_node_unreachable}
    end
  end

  defp monitor_observer(state, observer_pid) do
    monitor_ref = Process.monitor(observer_pid)

    state
    |> mark_available()
    |> Map.merge(%{observer_pid: observer_pid, monitor_ref: monitor_ref})
  end

  defp flush_queue(%{observer_pid: observer_pid} = state) do
    case :queue.out(state.queue) do
      {{:value, event}, queue} ->
        # TODO: consider using `send_after` to avoid blocking the GenServer if the observer is slow.
        # Using send as best-effort delivery, since the observer may be slow or unresponsive.
        send(observer_pid, {:beam_probe_event, event})
        flush_queue(%{state | queue: queue})

      {:empty, _queue} ->
        state
    end
  end

  defp enqueue(event, state) do
    if :queue.len(state.queue) >= state.max_queue_size do
      dropped_count = state.dropped_count + 1

      if dropped_count == 1 or rem(dropped_count, 100) == 0 do
        Logger.warning(
          "EventForwarder queue is full; dropped #{dropped_count} event(s), latest=#{inspect(event.event)}"
        )
      end

      %{state | dropped_count: dropped_count}
    else
      state
      |> Map.update!(:queue, &:queue.in(event, &1))
      |> maybe_schedule_retry()
    end
  end

  defp maybe_schedule_retry(%{retry_ref: nil, queue: queue} = state) do
    if :queue.is_empty(queue) do
      state
    else
      retry_ref = Process.send_after(self(), :retry, state.retry_interval)
      %{state | retry_ref: retry_ref}
    end
  end

  defp maybe_schedule_retry(state), do: state

  defp mark_available(%{availability: :available} = state), do: state

  defp mark_available(state) do
    Logger.info("EventForwarder connected to observer")
    %{state | availability: :available}
  end

  defp mark_unavailable(%{availability: {:unavailable, reason}} = state, reason), do: state

  defp mark_unavailable(state, reason) do
    Logger.warning("EventForwarder cannot reach observer: #{inspect(reason)}; buffering events")
    %{state | availability: {:unavailable, reason}}
  end

  defp positive_integer!(config, key, default) do
    case Keyword.get(config, key, default) do
      value when is_integer(value) and value > 0 -> value
      _ -> raise ArgumentError, "#{key} must be a positive integer"
    end
  end

  @doc """
  Queues an event for delivery to the collector.

  The event must be a map containing an `:event` key. `:ok` means the
  forwarder accepted the cast; it does not mean the collector received it.
  """
  def forward(%{event: _} = event) do
    GenServer.cast(__MODULE__, {:forward, event})
  end

  def forward(event), do: {:error, {:invalid_event, event}}

  @doc """
  Returns the current queue size, dropped-event count, and observer availability.

  Availability is `:unknown`, `:available`, or `{:unavailable, reason}`.
  """
  def stats do
    GenServer.call(__MODULE__, :stats)
  end
end
