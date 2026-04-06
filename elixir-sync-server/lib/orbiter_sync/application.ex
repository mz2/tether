defmodule OrbiterSync.Application do
  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    port = Application.get_env(:orbiter_sync, :port, 6420)

    children =
      [
        {Registry, keys: :unique, name: OrbiterSync.RoomRegistry},
        {DynamicSupervisor, name: OrbiterSync.RoomSupervisor, strategy: :one_for_one},
        maybe_db_child(),
        {Bandit, plug: OrbiterSync.Router, port: port, scheme: :http}
      ]
      |> List.flatten()

    Logger.info("Starting Loro sync server on port #{port}")
    Logger.info("WebSocket endpoint: ws://localhost:#{port}/actors/room/{roomId}")

    opts = [strategy: :one_for_one, name: OrbiterSync.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp maybe_db_child do
    case Application.get_env(:orbiter_sync, :database_url) do
      url when is_binary(url) and url != "" ->
        Logger.info("Postgres configured — persistence enabled")
        [{OrbiterSync.Db, url}]

      _ ->
        Logger.warning("DATABASE_URL not set — running without persistence (in-memory only)")
        []
    end
  end
end
