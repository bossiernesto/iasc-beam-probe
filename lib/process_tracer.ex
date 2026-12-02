defmodule ProcessTracer do
  use GenServer
  require Logger

  @process_trace_events [
    :spawn,
    :spawned,
    :exit,
    :register,
    :unregister,
    :link,
    :unlink,
    :getting_linked,
    :getting_unlinked
  ]

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    config = Application.get_env(:iasc_beam_probe, __MODULE__, [])
    debug = Keyword.get(opts, :debug, Keyword.get(config, :debug, false))

    unless is_boolean(debug) do
      raise ArgumentError, "ProcessTracer debug option must be a boolean"
    end

    session = :trace.session_create(:process_lifecycle, self(), [])

    :trace.process(session, :all, true, [:procs])

    {:ok, %{session: session, debug: debug}}
  end

  @impl true
  def handle_info(message, state)
      when is_tuple(message) and tuple_size(message) >= 4 and
             elem(message, 0) == :trace and elem(message, 2) in @process_trace_events do
    event = normalize(message)

    if state.debug do
      Logger.debug("ProcessTracer event=#{inspect(event)}")
    end

    EventForwarder.forward(event)
    {:noreply, state}
  end

  @impl true
  def handle_info(_, state) do
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, state) do
    :trace.session_destroy(state.session)
    :ok
  end

  defp normalize({:trace, pid, :spawn, spawned_pid, mfa}) do
    process_event(:spawn, pid, %{related_pid: spawned_pid, mfa: mfa})
  end

  defp normalize({:trace, pid, :spawned, parent_pid, mfa}) do
    process_event(:spawned, pid, %{related_pid: parent_pid, mfa: mfa})
  end

  defp normalize({:trace, pid, :exit, reason}) do
    process_event(:exit, pid, %{reason: reason})
  end

  defp normalize({:trace, pid, event, registered_name})
       when event in [:register, :unregister] do
    process_event(event, pid, %{name: registered_name})
  end

  defp normalize({:trace, pid, event, related_pid})
       when event in [:link, :unlink, :getting_linked, :getting_unlinked] do
    process_event(event, pid, %{related_pid: related_pid})
  end

  defp process_event(event, pid, details) do
    Map.merge(
      %{
        event: event,
        node: node(),
        pid: pid,
        occurred_at: System.system_time(:millisecond)
      },
      details
    )
  end
end
