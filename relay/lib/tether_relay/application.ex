defmodule TetherRelay.Application do
  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    port = Application.get_env(:tether_relay, :port, 6420)

    ip = Application.get_env(:tether_relay, :bind_ip, :any)

    children =
      [
        # Stop rooms and flush pending snapshots before stopping the database.
        maybe_db_child(),
        {Registry, keys: :unique, name: TetherRelay.RoomRegistry},
        {DynamicSupervisor, name: TetherRelay.RoomSupervisor, strategy: :one_for_one},
        {Bandit, plug: TetherRelay.Router, ip: ip, port: port, scheme: :http}
      ]
      |> List.flatten()

    Logger.info("Starting Loro sync server on port #{port}")
    Logger.info("Listening on #{inspect(ip)} for /gateway/{actor_id}/websocket/")

    opts = [strategy: :one_for_one, name: TetherRelay.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp maybe_db_child do
    if TetherRelay.Db.configured?() do
      [{TetherRelay.Db, []}]
    else
      Logger.warning("Postgres not configured — running without persistence (in-memory only)")
      []
    end
  end
end
