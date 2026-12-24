import Config

config :tether_relay,
  port: String.to_integer(System.get_env("PORT") || "6420"),
  max_connections:
    String.to_integer(System.get_env("ROOM_MAX_CONNECTIONS") || "8"),
  max_message_size:
    String.to_integer(System.get_env("ROOM_MAX_MESSAGE_SIZE") || "#{256 * 1024}"),
  rate_limit_window_ms:
    String.to_integer(System.get_env("ROOM_RATE_LIMIT_WINDOW_MS") || "1000"),
  rate_limit_max_messages:
    String.to_integer(System.get_env("ROOM_RATE_LIMIT_MAX_MESSAGES") || "60"),
  room_ttl_ms:
    String.to_integer(System.get_env("ROOM_TTL_MS") || "#{60 * 60 * 1_000}"),
  compaction_interval_ms:
    String.to_integer(System.get_env("ROOM_COMPACTION_INTERVAL_MS") || "#{5 * 60 * 1_000}"),
  cors_origins:
    (System.get_env("CORS_ORIGINS") || "")
    |> String.split(",", trim: true)
    |> Enum.map(&String.trim/1),
  save_debounce_ms:
    String.to_integer(System.get_env("SAVE_DEBOUNCE_MS") || "2000")

if database_url = System.get_env("DATABASE_URL") do
  config :tether_relay, database_url: database_url
end
