defmodule TetherRelay.Application do
  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    port = Application.get_env(:tether_relay, :port, 6420)

    ip = Application.get_env(:tether_relay, :bind_ip, :any)

    children =
      [
        {Registry, keys: :unique, name: TetherRelay.RoomRegistry},
        {DynamicSupervisor, name: TetherRelay.RoomSupervisor, strategy: :one_for_one},
        maybe_db_child(),
        {Bandit, plug: TetherRelay.Router, ip: ip, port: port, scheme: :http}
      ]
      |> List.flatten()

    Logger.info("Starting Loro sync server on port #{port}")
    Logger.info("Listening on #{inspect(ip)} for /gateway/{actor_id}/websocket/")

    opts = [strategy: :one_for_one, name: TetherRelay.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp maybe_db_child do
    case Application.get_env(:tether_relay, :database_url) do
      url when is_binary(url) and url != "" ->
        Logger.info("Postgres configured — persistence enabled")
        [{TetherRelay.Db, url}]

      _ ->
        Logger.warning("DATABASE_URL not set — running without persistence (in-memory only)")
        []
    end
  end
end
