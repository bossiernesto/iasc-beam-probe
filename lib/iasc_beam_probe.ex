defmodule IascBeamProbe do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      EventForwarder,
      ProcessTracer,
      NodeTracer,
      NodeMetrics
    ]

    Supervisor.start_link(children,
      strategy: :one_for_one,
      name: IascBeamProbe.Supervisor
    )
  end
end
