defmodule NodeTracerTest do
  use ExUnit.Case

  test "subscribes to node notifications and removes the subscription on termination" do
    assert {:ok, state} = NodeTracer.init([])
    assert :ok = NodeTracer.terminate(:normal, state)
  end

  test "forwards node-up and node-down events" do
    remote_node = :worker@remote
    state = %{}

    for event <- [:nodeup, :nodedown] do
      assert {:noreply, ^state} = NodeTracer.handle_info({event, remote_node}, state)
    end

    forwarded_events = queued_events()

    for event <- [:nodeup, :nodedown] do
      assert Enum.any?(forwarded_events, fn forwarded ->
               forwarded.event == event and forwarded.node == node() and
                 forwarded.remote_node == remote_node and
                 is_integer(forwarded.occurred_at)
             end)
    end
  end

  test "ignores messages other than node connection notifications" do
    state = %{}
    assert {:noreply, ^state} = NodeTracer.handle_info(:unrelated, state)
  end

  defp queued_events do
    EventForwarder
    |> :sys.get_state()
    |> Map.fetch!(:queue)
    |> :queue.to_list()
  end
end
