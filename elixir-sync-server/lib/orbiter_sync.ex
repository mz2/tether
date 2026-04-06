defmodule OrbiterSync do
  @moduledoc """
  Loro CRDT sync server — Elixir port of the Rivet-based TypeScript server.

  API-compatible with the Rust loro-sync client's RivetKit resolution flow:
  1. PUT /actors → resolves/creates actor, returns actor_id
  2. WebSocket /gateway/{actor_id}/websocket/ → room collaboration
  """
end
