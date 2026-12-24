defmodule TetherRelay.Protocol do
  @moduledoc """
  Protocol message framing for Loro sync.

  Wire format:
  - `%LOR<binary>` — Loro CRDT document updates
  - `%EPH<json>`   — Ephemeral presence/broadcast data
  """

  @lor_prefix "%LOR"
  @eph_prefix "%EPH"
  @lor_prefix_bytes @lor_prefix

  @doc "Parse an incoming WebSocket message."
  @spec parse_message(binary() | String.t()) ::
          {:loro, binary()} | {:ephemeral, map()} | {:unknown, binary() | String.t()}
  def parse_message(<<@lor_prefix, rest::binary>>) when is_binary(rest) do
    {:loro, rest}
  end

  def parse_message(<<@eph_prefix, rest::binary>>) do
    case Jason.decode(rest) do
      {:ok, data} -> {:ephemeral, data}
      _ -> {:unknown, <<@eph_prefix, rest::binary>>}
    end
  end

  def parse_message(message) when is_binary(message) do
    {:unknown, message}
  end

  @doc "Create a Loro update message (binary frame with %LOR prefix)."
  @spec create_loro_message(binary()) :: binary()
  def create_loro_message(data) when is_binary(data) do
    <<@lor_prefix_bytes, data::binary>>
  end

  @doc "Create an ephemeral message (text frame with %EPH prefix)."
  @spec create_ephemeral_message(term()) :: String.t()
  def create_ephemeral_message(data) do
    @eph_prefix <> Jason.encode!(data)
  end
end
