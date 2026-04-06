defmodule OrbiterSync.Protections do
  @moduledoc """
  Room protection mechanisms: rate limiting, connection caps,
  message size limits, and room TTL.
  """

  @doc "Get the protection config from application env."
  def config do
    %{
      max_connections: Application.get_env(:orbiter_sync, :max_connections, 8),
      max_message_size: Application.get_env(:orbiter_sync, :max_message_size, 256 * 1024),
      rate_limit_window_ms: Application.get_env(:orbiter_sync, :rate_limit_window_ms, 1_000),
      rate_limit_max_messages: Application.get_env(:orbiter_sync, :rate_limit_max_messages, 60),
      room_ttl_ms: Application.get_env(:orbiter_sync, :room_ttl_ms, 60 * 60 * 1_000),
      compaction_interval_ms:
        Application.get_env(:orbiter_sync, :compaction_interval_ms, 5 * 60 * 1_000)
    }
  end

  @doc "Check if message is within size limit. Returns {:ok, size} or {:error, size}."
  @spec check_message_size(binary() | String.t(), non_neg_integer()) ::
          {:ok, non_neg_integer()} | {:error, non_neg_integer()}
  def check_message_size(message, max_size) do
    size = byte_size(message)
    if size <= max_size, do: {:ok, size}, else: {:error, size}
  end

  @doc "Check if the room can accept another connection."
  @spec check_connection_cap(non_neg_integer(), non_neg_integer()) :: boolean()
  def check_connection_cap(current_count, max), do: current_count < max

  @doc "Check if room has expired based on last activity timestamp."
  @spec check_room_expired(integer(), integer(), integer() | nil) :: boolean()
  def check_room_expired(timestamp_ms, ttl_ms, now \\ nil)
  def check_room_expired(_timestamp_ms, ttl_ms, _now) when ttl_ms <= 0, do: false

  def check_room_expired(timestamp_ms, ttl_ms, now) do
    now = now || System.system_time(:millisecond)
    now - timestamp_ms >= ttl_ms
  end
end

defmodule OrbiterSync.RateLimiter do
  @moduledoc """
  Per-client sliding-window rate limiter.

  Implemented as a simple Agent holding a map of client_id => [timestamps].
  """
  use Agent

  def start_link(opts \\ []) do
    window_ms = Keyword.get(opts, :window_ms, 1_000)
    max_messages = Keyword.get(opts, :max_messages, 60)

    Agent.start_link(fn ->
      %{clients: %{}, window_ms: window_ms, max_messages: max_messages}
    end)
  end

  @doc "Record a message from client_id. Returns true if allowed, false if rate-limited."
  @spec track(pid(), integer(), integer()) :: boolean()
  def track(limiter, client_id, now \\ System.system_time(:millisecond)) do
    Agent.get_and_update(limiter, fn state ->
      cutoff = now - state.window_ms
      timestamps = Map.get(state.clients, client_id, [])
      timestamps = Enum.filter(timestamps, &(&1 > cutoff))

      if length(timestamps) >= state.max_messages do
        {false, state}
      else
        timestamps = timestamps ++ [now]
        {true, %{state | clients: Map.put(state.clients, client_id, timestamps)}}
      end
    end)
  end

  @doc "Remove tracking state for a disconnected client."
  def remove(limiter, client_id) do
    Agent.update(limiter, fn state ->
      %{state | clients: Map.delete(state.clients, client_id)}
    end)
  end
end
