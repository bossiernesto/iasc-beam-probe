defmodule IascBeamProbeTest do
  use ExUnit.Case
  import ExUnit.CaptureLog

  test "starts its workers under the application supervisor" do
    assert Process.whereis(ProcessTracer)
    assert Process.whereis(NodeTracer)
    assert Process.whereis(EventForwarder)
    assert Process.whereis(NodeMetrics)

    child_ids =
      IascBeamProbe.Supervisor
      |> Supervisor.which_children()
      |> Enum.map(&elem(&1, 0))

    assert Enum.sort(child_ids) ==
             Enum.sort([EventForwarder, ProcessTracer, NodeTracer, NodeMetrics])

    refute :sys.get_state(ProcessTracer).debug
  end

  test "logs normalized process events when debug mode is enabled" do
    log =
      capture_log([level: :debug], fn ->
        assert {:noreply, %{debug: true}} =
                 ProcessTracer.handle_info(
                   {:trace, self(), :exit, :debug_test},
                   %{debug: true}
                 )
      end)

    assert log =~ "ProcessTracer event="
    assert log =~ "debug_test"
  end
end
