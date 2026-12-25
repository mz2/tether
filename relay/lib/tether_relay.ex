defmodule TetherRelay do
  @moduledoc """
  Tether synchronizes Loro documents over WebSockets.

  1. PUT /actors → resolves/creates actor, returns actor_id
  2. WebSocket /gateway/{actor_id}/websocket/ → room collaboration
  """
end
