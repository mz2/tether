import Config

config :tether_relay,
  legacy_health: System.get_env("TETHER_LEGACY_HEALTH") == "1",
  port: String.to_integer(System.get_env("PORT") || "6420"),
  max_connections: String.to_integer(System.get_env("ROOM_MAX_CONNECTIONS") || "8"),
  max_message_size: String.to_integer(System.get_env("ROOM_MAX_MESSAGE_SIZE") || "#{256 * 1024}"),
  rate_limit_window_ms: String.to_integer(System.get_env("ROOM_RATE_LIMIT_WINDOW_MS") || "1000"),
  rate_limit_max_messages:
    String.to_integer(System.get_env("ROOM_RATE_LIMIT_MAX_MESSAGES") || "60"),
  room_ttl_ms: String.to_integer(System.get_env("ROOM_TTL_MS") || "#{60 * 60 * 1_000}"),
  compaction_interval_ms:
    String.to_integer(System.get_env("ROOM_COMPACTION_INTERVAL_MS") || "#{5 * 60 * 1_000}"),
  cors_origins:
    (System.get_env("CORS_ORIGINS") || "")
    |> String.split(",", trim: true)
    |> Enum.map(&String.trim/1),
  save_debounce_ms: String.to_integer(System.get_env("SAVE_DEBOUNCE_MS") || "2000")

if ip = System.get_env("BIND_IP") do
  # A typo in a private bind address must never expose the relay on all interfaces.
  case :inet.parse_strict_address(String.to_charlist(ip)) do
    {:ok, address} -> config :tether_relay, :bind_ip, address
    _ -> raise "BIND_IP must be a literal IPv4 or IPv6 address"
  end
end

case {System.get_env("DATABASE_URL"), System.get_env("TETHER_DATABASE_FILE")} do
  {nil, nil} -> :ok
  {url, nil} -> config :tether_relay, database_url: url
  {nil, path} when path != "" -> config :tether_relay, database_file: path
  _ -> raise "Set only one of DATABASE_URL and TETHER_DATABASE_FILE to a nonempty value"
end

if digest = System.get_env("TETHER_TOKEN_SHA256") do
  case Base.decode16(digest, case: :mixed) do
    {:ok, <<hash::binary-size(32)>>} -> config :tether_relay, :token_sha256, hash
    _ -> raise "TETHER_TOKEN_SHA256 must be a 64-digit hexadecimal SHA-256 digest"
  end
end
