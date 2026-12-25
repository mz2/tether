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

By default the relay has no authentication. Limit access to a trusted network.
Never put credentials, terminal output or private data in a room.

```bash
# In-memory (no persistence)
BIND_IP=127.0.0.1 mix run --no-halt

# With Postgres
DATABASE_URL=postgresql://user:pass@localhost:5432/tether_relay mix run --no-halt
```

## Application credentials

For a single application, generate a random token with at least 32 bytes of
entropy. Set `TETHER_TOKEN_SHA256` to the hex SHA-256 digest of the exact
token string without a trailing newline. An empty or malformed digest stops
startup. When the setting is absent the relay preserves anonymous access for
existing clients.

The client sends `Authorization: Bearer <token>` on both `PUT /actors` and the
WebSocket upgrade. Only the health check needs no credential. Use HTTPS and
WSS with a trusted TLS terminator and isolate the backend from other networks.
The credential grants all operations across the entire relay. Use separate
instances and databases for separate trust boundaries. Restart with a new
digest to rotate the token and disconnect existing sessions.

The native CLI reads a private JSON file through `--credentials-file` or
`TETHER_CREDENTIALS_FILE`. Store the file outside the repository with mode
0600. It contains a `relay` HTTPS origin and a `token` string. An optional
`connect_ip` overrides DNS for a private address while preserving the TLS
hostname. An explicit `--relay` or `TETHER_RELAY_URL` must match the file.
The Rust client exposes `RelayCredentials::resolve` and
`connect_with_credentials` for the same flow.

Keep the credential on the application backend. Browser clients should go
through their application's authenticated proxy. A room name or gateway ID
alone never proves authorisation.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `BIND_IP` | All interfaces | Literal IPv4 or IPv6 listen address. Invalid values stop startup. |
| `PORT` | `6420` | Server port |
| `TETHER_TOKEN_SHA256` | unset | Optional application credential digest |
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
