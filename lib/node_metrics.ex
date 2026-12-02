defmodule NodeMetrics do
  use GenServer

  @default_interval 1_000

  @spec start_link() :: :ignore | {:error, any()} | {:ok, pid()}
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  @spec init(keyword()) ::
          {:ok,
           %{
             interval: pos_integer(),
             scheduler_sample: [{any(), any(), any()}],
             timer_ref: reference()
           }}
  def init(opts) do
    config = Application.get_env(:iasc_beam_probe, __MODULE__, [])
    interval = Keyword.get(opts, :interval, Keyword.get(config, :interval, @default_interval))

    unless is_integer(interval) and interval > 0 do
      raise ArgumentError, "NodeMetrics interval must be a positive integer"
    end

    :erlang.system_flag(:scheduler_wall_time, true)
    timer_ref = Process.send_after(self(), :collect_metrics, interval)

    {:ok,
     %{
       interval: interval,
       timer_ref: timer_ref,
       scheduler_sample: scheduler_wall_time()
     }}
  end

  @impl true
  def handle_info(:collect_metrics, state) do
    current_scheduler_sample = scheduler_wall_time()
    EventForwarder.forward(collect_metrics(state.scheduler_sample, current_scheduler_sample))

    timer_ref = Process.send_after(self(), :collect_metrics, state.interval)

    {:noreply, %{state | timer_ref: timer_ref, scheduler_sample: current_scheduler_sample}}
  end

  defp collect_metrics(previous_scheduler_sample, current_scheduler_sample) do
    {reductions, reductions_since_last_call} = :erlang.statistics(:reductions)
    {garbage_collections, words_reclaimed, _} = :erlang.statistics(:garbage_collection)

    %{
      event: :node_metrics,
      node: node(),
      occurred_at: System.system_time(:millisecond),
      process_count: :erlang.system_info(:process_count),
      memory_bytes: Map.new(:erlang.memory()),
      scheduler_utilization:
        scheduler_utilization(previous_scheduler_sample, current_scheduler_sample),
      reductions: %{
        total: reductions,
        since_last_call: reductions_since_last_call
      },
      garbage_collection: %{
        total_collections: garbage_collections,
        words_reclaimed: words_reclaimed
      },
      run_queues: %{
        total: :erlang.statistics(:run_queue),
        lengths: :erlang.statistics(:run_queue_lengths_all)
      },
      port_count: :erlang.system_info(:port_count),
      ets_table_count: length(:ets.all())
    }
  end

  defp scheduler_wall_time do
    case :erlang.statistics(:scheduler_wall_time) do
      :undefined -> []
      scheduler_stats -> scheduler_stats
    end
  end

  defp scheduler_utilization(previous, current) do
    previous_by_id =
      Map.new(previous, fn {scheduler_id, active_time, total_time} ->
        {scheduler_id, {active_time, total_time}}
      end)

    Map.new(current, fn {scheduler_id, active_time, total_time} ->
      utilization =
        case Map.get(previous_by_id, scheduler_id) do
          {previous_active_time, previous_total_time}
          when total_time > previous_total_time ->
            (active_time - previous_active_time) / (total_time - previous_total_time)

          _ ->
            nil
        end

      {scheduler_id, utilization}
    end)
  end
end
