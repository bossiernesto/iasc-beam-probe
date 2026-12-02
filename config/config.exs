import Config

config :iasc_beam_probe, EventForwarder,
  observer_node: nil,
  observer_name: :beam_probe_collector,
  retry_interval: 1_000,
  max_queue_size: 10_000,
  rpc_timeout: 500

config :iasc_beam_probe, ProcessTracer, debug: false

config :iasc_beam_probe, NodeMetrics, interval: 1_000
