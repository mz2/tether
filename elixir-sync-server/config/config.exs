import Config

config :orbiter_sync,
  port: 6420,
  max_connections: 8,
  max_message_size: 256 * 1024,
  rate_limit_window_ms: 1_000,
  rate_limit_max_messages: 60,
  room_ttl_ms: 60 * 60 * 1_000,
  compaction_interval_ms: 5 * 60 * 1_000,
  save_debounce_ms: 2_000

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id]

import_config "#{config_env()}.exs"
