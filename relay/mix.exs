defmodule TetherRelay.MixProject do
  use Mix.Project

  def project do
    [
      app: :tether_relay,
      version: "0.1.0",
      elixir: "~> 1.16",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger, :ssl],
      mod: {TetherRelay.Application, []}
    ]
  end

  defp deps do
    [
      {:loro, path: "../bindings/loro_elixir"},
      {:plug, "~> 1.16"},
      {:bandit, "~> 1.6"},
      {:websock_adapter, "~> 0.5"},
      {:jason, "~> 1.4"},
      {:postgrex, "~> 0.19"},
      {:plug_cowboy, "~> 2.7", only: :test},
      {:corsica, "~> 2.1"}
    ]
  end
end
