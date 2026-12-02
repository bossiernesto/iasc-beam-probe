defmodule ProcessTracerTest do
  use ExUnit.Case

  test "normalizes all supported process trace messages" do
    pid = self()
    related_pid = self()
    mfa = {Kernel, :self, []}

    messages = [
      {:trace, pid, :spawn, related_pid, mfa},
      {:trace, pid, :spawned, related_pid, mfa},
      {:trace, pid, :exit, :normal},
      {:trace, pid, :register, :tracer_test_name},
      {:trace, pid, :unregister, :tracer_test_name},
      {:trace, pid, :link, related_pid},
      {:trace, pid, :unlink, related_pid},
      {:trace, pid, :getting_linked, related_pid},
      {:trace, pid, :getting_unlinked, related_pid}
    ]

    Enum.each(messages, fn message ->
      assert {:noreply, %{debug: false}} =
               ProcessTracer.handle_info(message, %{debug: false})
    end)

    forwarded_events =
      EventForwarder
      |> :sys.get_state()
      |> Map.fetch!(:queue)
      |> :queue.to_list()

    expected_events = [
      %{event: :spawn, pid: pid, related_pid: related_pid, mfa: mfa},
      %{event: :spawned, pid: pid, related_pid: related_pid, mfa: mfa},
      %{event: :exit, pid: pid, reason: :normal},
      %{event: :register, pid: pid, name: :tracer_test_name},
      %{event: :unregister, pid: pid, name: :tracer_test_name},
      %{event: :link, pid: pid, related_pid: related_pid},
      %{event: :unlink, pid: pid, related_pid: related_pid},
      %{event: :getting_linked, pid: pid, related_pid: related_pid},
      %{event: :getting_unlinked, pid: pid, related_pid: related_pid}
    ]

    for expected <- expected_events do
      assert Enum.any?(forwarded_events, &contains_fields?(&1, expected))
    end
  end

  test "captures a process spawn and its exit from the BEAM" do
    parent = self()
    exit_reason = :native_trace_test_exit

    child =
      spawn(fn ->
        send(parent, :child_started)
        exit(exit_reason)
      end)

    assert_receive :child_started

    assert_eventually(fn ->
      forwarded_events = queued_events()

      Enum.any?(forwarded_events, fn event ->
        event.event == :spawn and event.pid == parent and event.related_pid == child
      end) and
        Enum.any?(forwarded_events, fn event ->
          event.event == :exit and event.pid == child and event.reason == exit_reason
        end)
    end)
  end

  test "ignores messages that are not trace events" do
    state = %{debug: false}
    assert {:noreply, ^state} = ProcessTracer.handle_info(:unrelated, state)
  end

  test "rejects a non-boolean debug option" do
    assert_raise ArgumentError, fn -> ProcessTracer.init(debug: :yes) end
  end

  test "destroys its trace session when terminating" do
    session = :trace.session_create(:process_tracer_test_cleanup, self(), [])
    assert :ok = ProcessTracer.terminate(:normal, %{session: session})
  end

  defp queued_events do
    EventForwarder
    |> :sys.get_state()
    |> Map.fetch!(:queue)
    |> :queue.to_list()
  end

  defp contains_fields?(event, expected) do
    Enum.all?(expected, fn {key, value} -> Map.get(event, key) == value end)
  end

  defp assert_eventually(predicate, timeout_ms \\ 1_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    assert_eventually_until(predicate, deadline)
  end

  defp assert_eventually_until(predicate, deadline) do
    if predicate.() do
      :ok
    else
      if System.monotonic_time(:millisecond) >= deadline do
        flunk("condition was not met before the timeout")
      end

      Process.sleep(10)
      assert_eventually_until(predicate, deadline)
    end
  end
end
