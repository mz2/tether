defmodule Loro.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/mz2/tether/tree/main/bindings/loro_elixir"

  def project do
    [
      app: :loro,
      version: @version,
      elixir: "~> 1.16",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      package: package(),
      description: "Elixir bindings for the Loro CRDT library via Rustler NIF",
      docs: docs(),
      name: "Loro",
      source_url: @source_url
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp deps do
    [
      {:rustler, "~> 0.35"},
      {:jason, "~> 1.4"},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      name: "loro",
      licenses: ["MIT"],
      links: %{
        "GitHub" => @source_url
      },
      files: [
        "lib",
        "native/loro_nif/src",
        "native/loro_nif/Cargo.toml",
        "native/loro_nif/Cargo.lock",
        "native/loro_nif/.cargo",
        "mix.exs",
        "README.md",
        "LICENSE",
        "CHANGELOG.md"
      ]
    ]
  end

  defp docs do
    [
      main: "Loro",
      extras: ["README.md", "CHANGELOG.md"]
    ]
  end
end
