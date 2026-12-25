defmodule TetherRelay.Router do
  @moduledoc """
  HTTP endpoints for the Tether relay:

  - `PUT /actors`                          → resolve/create actor, returns actor_id
  - `GET /gateway/:actor_id/websocket/`    → WebSocket upgrade for room
  - `GET /health`                          → Health check
  """
  use Plug.Router

  plug(Plug.Logger)

  plug(Corsica,
    origins: {__MODULE__, :allowed_origin?, []},
    allow_methods: ~w(GET PUT POST OPTIONS),
    allow_headers: ~w(content-type)
  )

  plug(:authorize)
  plug(:match)
  plug(:dispatch)

  # A gateway URL is deterministic and can be used without calling /actors.
  # Authenticate both requests before creating a room or sending any snapshot.
  defp authorize(%{method: "GET", path_info: [path]} = conn, _opts)
       when path in ["health", "ready"],
       do: conn

  defp authorize(conn, _opts) do
    case Application.get_env(:tether_relay, :token_sha256) do
      nil ->
        conn

      digest ->
        if authorized?(get_req_header(conn, "authorization"), digest) do
          delete_req_header(conn, "authorization")
        else
          conn
          |> put_resp_header("www-authenticate", "Bearer")
          |> send_resp(401, "Unauthorized")
          |> halt()
        end
    end
  end

  defp authorized?(["Bearer " <> token], digest) when byte_size(token) > 0,
    do: Plug.Crypto.secure_compare(:crypto.hash(:sha256, token), digest)

  defp authorized?(_, _), do: false

  # --- Health check ---

  get "/health" do
    server =
      if Application.get_env(:tether_relay, :legacy_health, false),
        do: "rivetkit-compatible",
        else: "tether"

    conn
    |> put_resp_content_type("application/json")
    |> send_resp(200, Jason.encode!(%{"status" => "ok", "server" => server}))
  end

  get "/ready" do
    if TetherRelay.Db.ready?(),
      do: send_resp(conn, 200, "Ready"),
      else: send_resp(conn, 503, "Unavailable")
  end

  # --- Actor resolution ---
  # The Rust client sends:
  #   PUT /actors
  #   {"name": "room", "key": "[\"room-name\"]", ...}
  # Response:
  #   {"actor": {"actor_id": "<id>"}, "created": true/false}

  put "/actors" do
    {:ok, body, conn} = Plug.Conn.read_body(conn)

    case Jason.decode(body) do
      {:ok, %{"name" => "room", "key" => key}} ->
        # key is a JSON-encoded array string, e.g. "[\"my-room\"]"
        room_name = parse_room_key(key)
        # Use a deterministic actor_id based on room name
        actor_id = room_name_to_actor_id(room_name)

        # Ensure the room process exists
        TetherRelay.Room.ensure_started(actor_id)

        response = %{
          "actor" => %{
            "actor_id" => actor_id,
            "name" => "room"
          },
          "created" => true
        }

        conn
        |> put_resp_content_type("application/json")
        |> send_resp(200, Jason.encode!(response))

      _ ->
        conn
        |> put_resp_content_type("application/json")
        |> send_resp(400, Jason.encode!(%{"error" => "Invalid request body"}))
    end
  end

  # --- WebSocket gateway ---
  # Path: /gateway/:actor_id/websocket/
  # The trailing slash is optional.

  get "/gateway/:actor_id/websocket" do
    upgrade_websocket(conn, actor_id)
  end

  get "/gateway/:actor_id/websocket/" do
    upgrade_websocket(conn, actor_id)
  end

  # Catch-all
  match _ do
    send_resp(conn, 404, "Not found")
  end

  # --- Helpers ---

  defp upgrade_websocket(conn, actor_id) do
    conn
    |> WebSockAdapter.upgrade(TetherRelay.WebSocketHandler, [actor_id: actor_id], timeout: 60_000)
    |> halt()
  end

  defp parse_room_key(key) when is_binary(key) do
    case Jason.decode(key) do
      {:ok, [room_name | _]} when is_binary(room_name) -> room_name
      _ -> key
    end
  end

  defp parse_room_key(key), do: to_string(key)

  defp room_name_to_actor_id(room_name) do
    # Generate a deterministic actor ID from room name.
    # This ID also keys persisted snapshots, so it must remain stable.
    :crypto.hash(:sha256, room_name)
    |> Base.hex_encode32(case: :lower, padding: false)
    |> binary_part(0, 24)
  end

  # --- CORS ---

  @doc """
  Whether a browser origin may call the relay. Localhost is always allowed;
  others come from `CORS_ORIGINS`: comma-separated origins, each exact
  (`https://app.example.com`) or with one leading wildcard label
  (`https://*.example.com`).
  """
  def allowed_origin?(_conn, origin) do
    local?(origin) or Enum.any?(cors_origins(), &origin_matches?(&1, origin))
  end

  defp local?(origin),
    do: Regex.match?(~r/^https?:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/, origin)

  defp cors_origins, do: Application.get_env(:tether_relay, :cors_origins, [])

  defp origin_matches?(pattern, origin) do
    case String.split(pattern, "*.", parts: 2) do
      [scheme, domain] ->
        String.starts_with?(origin, scheme) and String.ends_with?(origin, "." <> domain)

      [exact] ->
        exact == origin
    end
  end
end
