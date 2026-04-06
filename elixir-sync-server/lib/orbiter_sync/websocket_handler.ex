defmodule OrbiterSync.WebSocketHandler do
  @moduledoc """
  WebSock handler for room WebSocket connections.

  Receives messages from clients, forwards them to the Room GenServer,
  and sends responses back to the client.
  """
  @behaviour WebSock

  require Logger

  alias OrbiterSync.Room

  @impl WebSock
  def init(opts) do
    actor_id = Keyword.fetch!(opts, :actor_id)

    case Room.join(actor_id, self()) do
      {:ok, client_id} ->
        Logger.debug("WebSocket connected to room #{actor_id} as client #{client_id}")
        {:ok, %{actor_id: actor_id, client_id: client_id}}

      {:error, :room_expired} ->
        error =
          OrbiterSync.Protocol.create_ephemeral_message(%{
            "type" => "error",
            "code" => "room_expired",
            "message" => "Room has expired"
          })

        {:push, {:text, error}, %{actor_id: actor_id, client_id: nil}}

      {:error, :room_full} ->
        error =
          OrbiterSync.Protocol.create_ephemeral_message(%{
            "type" => "error",
            "code" => "room_full",
            "message" => "Room is full"
          })

        {:push, {:text, error}, %{actor_id: actor_id, client_id: nil}}
    end
  end

  @impl WebSock
  def handle_in({data, [opcode: :text]}, state) do
    Room.handle_ws_message(state.actor_id, self(), data)
    {:ok, state}
  end

  def handle_in({data, [opcode: :binary]}, state) do
    Room.handle_ws_message(state.actor_id, self(), data)
    {:ok, state}
  end

  @impl WebSock
  def handle_info({:send_text, message}, state) do
    {:push, {:text, message}, state}
  end

  def handle_info({:send_binary, message}, state) do
    {:push, {:binary, message}, state}
  end

  def handle_info(_msg, state) do
    {:ok, state}
  end

  @impl WebSock
  def terminate(_reason, state) do
    if state.client_id do
      Room.leave(state.actor_id, self())
    end

    :ok
  end
end
