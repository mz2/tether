import Config

config :tether_relay,
  port: 6421,
  max_connections: 3,
  max_message_size: 1024,
  rate_limit_window_ms: 500,
  rate_limit_max_messages: 5,
  room_ttl_ms: 2_000,
  compaction_interval_ms: 1_000,
  save_debounce_ms: 100

config :logger, level: :warning
