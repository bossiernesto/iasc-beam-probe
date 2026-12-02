# IascBeamProbe

For the architecture, event formats, and integration guide, see
[ARCHITECTURE.adoc](ARCHITECTURE.adoc).

`IascBeamProbe` is a small OTP application intended to run inside each BEAM
instance being observed. Its supervisor starts four workers:

- `ProcessTracer` captures BEAM process lifecycle events, normalizes them, and
  forwards them without knowing the observer's location.
- `NodeTracer` monitors node connections and forwards node-up and node-down
  events through the same event forwarder.
- `EventForwarder` sends events to the configured collector process. When the
  collector is unavailable, it retries and keeps a bounded in-memory FIFO queue.
  When that queue is full, new events are dropped and a warning is logged.
- `NodeMetrics` samples VM metrics every second and sends them through the same
  forwarder.

## Collector configuration

Set the observer node and its registered process in `config/config.exs`:

```elixir
config :iasc_beam_probe, EventForwarder,
  observer_node: :"collector@host",
  observer_name: :beam_probe_collector,
  retry_interval: 1_000,
  max_queue_size: 10_000,
  rpc_timeout: 500
```

Both nodes must use Erlang distribution and compatible cookies. The collector
must register a process under `observer_name`. It receives messages in this
shape:

```elixir
{:beam_probe_event, event_map}
```

Process events include `event`, `node`, `pid`, and `occurred_at`, plus
event-specific fields such as `reason`, `related_pid`, `mfa`, or `name`.
Metrics include process count, memory, per-scheduler utilization, reductions,
garbage collection, run queues, ports, and ETS table count.

To log normalized process events at the `:debug` level, configure:

```elixir
config :iasc_beam_probe, ProcessTracer, debug: true
```

This is disabled by default.

Metrics are sampled every second by default. Change the interval with:

```elixir
config :iasc_beam_probe, NodeMetrics, interval: 1_000
```

## Tests and coverage

Run the test suite with Mix's built-in coverage report:

```shell
mix test --cover
```

GitHub Actions runs this command on pushes and pull requests. The workflow
publishes the module and total coverage table in the run summary and uploads
the HTML report as a downloadable artifact.
