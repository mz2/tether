defmodule OrbiterSync.Router do
  @moduledoc """
  HTTP router implementing RivetKit-compatible endpoints:

  - `PUT /actors`                          → resolve/create actor, returns actor_id
  - `GET /gateway/:actor_id/websocket/`    → WebSocket upgrade for room
  - `GET /health`                          → Health check
  """
  use Plug.Router

  plug Plug.Logger
  plug Corsica,
    origins: [
      "https://orbiter.audio",
      "https://beta.orbiter.audio",
      ~r/^https:\/\/.*\.orbiter\.pages\.dev$/,
      ~r/^https:\/\/.*\.tonefield\.pages\.dev$/,
      ~r/^https?:\/\/localhost(:\d+)?$/,
      ~r/^https?:\/\/127\.0\.0\.1(:\d+)?$/
    ],
    allow_methods: ~w(GET PUT POST OPTIONS),
    allow_headers: ~w(content-type)
  plug :match
  plug :dispatch

  # --- Health check ---

  get "/health" do
    # Include "rivetkit" in the response body for compatibility with the
    # Rust loro-sync client's health check, which looks for that string.
    conn
    |> put_resp_content_type("application/json")
    |> send_resp(200, Jason.encode!(%{"status" => "ok", "server" => "rivetkit-compatible"}))
  end

  # --- RivetKit actor resolution ---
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
        OrbiterSync.Room.ensure_started(actor_id)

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
    |> WebSockAdapter.upgrade(OrbiterSync.WebSocketHandler, [actor_id: actor_id], timeout: 60_000)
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
    # Use a hash-based ID to match RivetKit's behavior of stable actor resolution.
    :crypto.hash(:sha256, room_name)
    |> Base.hex_encode32(case: :lower, padding: false)
    |> binary_part(0, 24)
  end
end
