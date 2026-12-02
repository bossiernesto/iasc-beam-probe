defmodule EventForwarderTest do
  use ExUnit.Case

  test "buffers events when no observer is configured" do
    stats_before = EventForwarder.stats()
    assert :ok = EventForwarder.forward(%{event: :test_event})
    stats_after = EventForwarder.stats()

    assert stats_after.queued >= stats_before.queued + 1
  end

  test "sends events to a registered local observer" do
    with_registered_collector(:beam_probe_test_collector, fn ->
      with_forwarder(
        [observer_node: node(), observer_name: :beam_probe_test_collector],
        fn forwarder ->
          event = %{event: :test_event}
          assert :ok = GenServer.cast(forwarder, {:forward, event})
          assert_receive {:beam_probe_event, ^event}, 500
          assert %{availability: :available} = GenServer.call(forwarder, :stats)
        end
      )
    end)
  end

  test "delivers buffered events after the observer becomes available" do
    with_forwarder(
      [
        observer_node: node(),
        observer_name: :beam_probe_test_collector,
        retry_interval: 10
      ],
      fn forwarder ->
        event = %{event: :test_event}
        assert :ok = GenServer.cast(forwarder, {:forward, event})
        assert %{queued: 1} = GenServer.call(forwarder, :stats)

        Process.register(self(), :beam_probe_test_collector)

        try do
          assert_receive {:beam_probe_event, ^event}, 500
          assert %{queued: 0, availability: :available} = GenServer.call(forwarder, :stats)
        after
          Process.unregister(:beam_probe_test_collector)
        end
      end
    )
  end

  test "drops new events when the bounded queue is full" do
    with_forwarder(
      [observer_node: nil, max_queue_size: 2, retry_interval: 10_000],
      fn forwarder ->
        assert :ok = GenServer.cast(forwarder, {:forward, %{event: :first}})
        assert %{queued: 1, dropped: 0} = GenServer.call(forwarder, :stats)

        assert :ok = GenServer.cast(forwarder, {:forward, %{event: :second}})
        assert %{queued: 2, dropped: 0} = GenServer.call(forwarder, :stats)

        assert :ok = GenServer.cast(forwarder, {:forward, %{event: :third}})
        assert %{queued: 2, dropped: 1} = GenServer.call(forwarder, :stats)

        for index <- 4..102 do
          assert :ok =
                   GenServer.cast(forwarder, {:forward, %{event: {:dropped, index}}})
        end

        assert %{queued: 2, dropped: 100} = GenServer.call(forwarder, :stats)

        queued_events =
          forwarder
          |> :sys.get_state()
          |> Map.fetch!(:queue)
          |> :queue.to_list()

        assert Enum.map(queued_events, & &1.event) == [:first, :second]
      end
    )
  end

  test "handles remote observers when this node is not distributed" do
    unless Node.alive?() do
      {:ok, state, {:continue, :connect}} =
        EventForwarder.init(observer_node: :observer@localhost)

      assert {:noreply, %{availability: {:unavailable, :observer_node_unreachable}}} =
               EventForwarder.handle_continue(:connect, state)
    end
  end

  test "keeps retrying when the observer remains unavailable" do
    {:ok, state, {:continue, :connect}} =
      EventForwarder.init(observer_node: nil, retry_interval: 100)

    {:noreply, state} = EventForwarder.handle_continue(:connect, state)
    state = %{state | queue: :queue.in(%{event: :pending}, state.queue)}

    {:noreply, next_state} = EventForwarder.handle_info(:retry, state)

    assert :queue.len(next_state.queue) == 1
    assert next_state.availability == {:unavailable, :observer_node_not_configured}
    assert is_reference(next_state.retry_ref)
    Process.cancel_timer(next_state.retry_ref)
  end

  test "marks a monitored observer as unavailable when it goes down" do
    observer_pid = self()
    monitor_ref = make_ref()
    state = %{observer_pid: observer_pid, monitor_ref: monitor_ref, availability: :available}

    assert {:noreply,
            %{
              observer_pid: nil,
              monitor_ref: nil,
              availability: {:unavailable, {:observer_down, :noproc}}
            }} =
             EventForwarder.handle_info(
               {:DOWN, monitor_ref, :process, observer_pid, :noproc},
               state
             )
  end

  test "ignores unrelated messages" do
    state = %{queue: :queue.new()}
    assert {:noreply, ^state} = EventForwarder.handle_info(:unrelated, state)
  end

  test "rejects invalid observer configuration" do
    invalid_options = [
      [observer_node: "not-a-node"],
      [observer_name: "not-an-atom"],
      [retry_interval: 0],
      [max_queue_size: 0],
      [rpc_timeout: 0]
    ]

    for opts <- invalid_options do
      assert_raise ArgumentError, fn -> EventForwarder.init(opts) end
    end
  end

  test "rejects values that are not event maps" do
    assert {:error, {:invalid_event, :not_an_event}} = EventForwarder.forward(:not_an_event)
  end

  defp with_forwarder(opts, fun) do
    {:ok, forwarder} = GenServer.start(EventForwarder, opts)

    try do
      fun.(forwarder)
    after
      if Process.alive?(forwarder), do: GenServer.stop(forwarder)
    end
  end

  defp with_registered_collector(name, fun) do
    Process.register(self(), name)

    try do
      fun.()
    after
      if Process.whereis(name) == self(), do: Process.unregister(name)
    end
  end
end
