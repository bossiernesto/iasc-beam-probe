defmodule NodeMetricsTest do
  use ExUnit.Case

  test "forwards a VM metrics snapshot" do
    state = :sys.get_state(NodeMetrics)
    assert {:noreply, next_state} = NodeMetrics.handle_info(:collect_metrics, state)
    Process.cancel_timer(next_state.timer_ref)

    metrics =
      EventForwarder
      |> :sys.get_state()
      |> Map.fetch!(:queue)
      |> :queue.to_list()
      |> Enum.find(&(&1.event == :node_metrics))

    assert %{event: :node_metrics} = metrics
    assert metrics.node == node()
    assert is_integer(metrics.process_count)
    assert is_map(metrics.memory_bytes)
    assert is_map(metrics.scheduler_utilization)

    assert Enum.all?(metrics.scheduler_utilization, fn {_scheduler, utilization} ->
             is_nil(utilization) or (utilization >= 0 and utilization <= 1)
           end)

    assert is_integer(metrics.reductions.total)
    assert is_integer(metrics.reductions.since_last_call)
    assert is_integer(metrics.garbage_collection.total_collections)
    assert is_integer(metrics.garbage_collection.words_reclaimed)
    assert is_integer(metrics.run_queues.total)
    assert is_list(metrics.run_queues.lengths)
    assert is_integer(metrics.port_count)
    assert is_integer(metrics.ets_table_count)
  end

  test "rejects a non-positive sampling interval" do
    assert_raise ArgumentError, fn -> NodeMetrics.init(interval: 0) end
  end

  test "marks scheduler utilization unavailable without a previous sample" do
    state = :sys.get_state(NodeMetrics)

    queued_before =
      EventForwarder
      |> :sys.get_state()
      |> Map.fetch!(:queue)
      |> :queue.len()

    {:noreply, next_state} =
      NodeMetrics.handle_info(:collect_metrics, %{state | scheduler_sample: []})

    Process.cancel_timer(next_state.timer_ref)

    metrics =
      EventForwarder
      |> :sys.get_state()
      |> Map.fetch!(:queue)
      |> :queue.to_list()
      |> Enum.drop(queued_before)
      |> Enum.find(&(&1.event == :node_metrics))

    assert %{event: :node_metrics} = metrics

    assert Enum.all?(metrics.scheduler_utilization, fn {_scheduler, utilization} ->
             is_nil(utilization)
           end)
  end
end
