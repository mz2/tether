# tether-relay

The tether sync server: Loro CRDT rooms over WebSocket, in Elixir. The Rust
`tether-client` (in `../client`) speaks its protocol; it keeps compatibility
with RivetKit's actor resolution flow, where it started.

## Architecture

- **Plug + Bandit** — HTTP server and WebSocket handling
- **GenServer per room** — equivalent to Rivet's actor model
- **Rustler NIF** — Loro CRDT operations via Rust FFI
- **Postgrex** — optional PostgreSQL persistence (graceful degradation to in-memory)

## API Compatibility

The server implements the RivetKit actor resolution protocol:

1. `PUT /actors` — resolves/creates a room actor, returns `actor_id`
2. `GET /gateway/{actor_id}/websocket/` — WebSocket upgrade for room collaboration
3. `GET /health` — health check

### Wire Protocol

- `%LOR<binary>` — Loro CRDT document updates
- `%EPH<json>` — Ephemeral messages (presence, custom broadcasts)

## Setup

```bash
mix deps.get
mix compile      # also builds the Rust NIF via Rustler
mix test
```

## Running

The relay has no authentication. Limit access to a trusted network or use an authenticating proxy.

```bash
# In-memory (no persistence)
BIND_IP=127.0.0.1 mix run --no-halt

# With Postgres
DATABASE_URL=postgresql://user:pass@localhost:5432/tether_relay mix run --no-halt
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `BIND_IP` | All interfaces | Literal IPv4 or IPv6 listen address. Invalid values stop startup. |
| `PORT` | `6420` | Server port |
| `DATABASE_URL` | _(none)_ | PostgreSQL connection URL |
| `ROOM_MAX_CONNECTIONS` | `8` | Max WebSocket connections per room |
| `ROOM_MAX_MESSAGE_SIZE` | `262144` | Max message size (bytes) |
| `ROOM_RATE_LIMIT_WINDOW_MS` | `1000` | Rate limit sliding window |
| `ROOM_RATE_LIMIT_MAX_MESSAGES` | `60` | Max messages per window per client |
| `ROOM_TTL_MS` | `3600000` | Room TTL from last activity (ms) |
| `ROOM_COMPACTION_INTERVAL_MS` | `300000` | Snapshot compaction interval (ms) |
| `CORS_ORIGINS` | _(none)_ | Browser origins allowed besides localhost, comma-separated; `https://*.example.com` matches subdomains |

## Deployment (Fly.io)

```bash
fly deploy
```

## Docker

Build from the repository root (the image needs `bindings/loro_elixir` too):

```bash
docker build -f relay/Dockerfile -t tether-relay .
```

```bash
# In-memory
docker compose up app

# With Postgres
docker compose --profile db up
```
