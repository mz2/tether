# tether

Real-time sync for [Loro](https://loro.dev) CRDT documents: a small relay
server and clients that keep a shared document in step across machines,
people and the agents working for them.

| Part | Path | What it is |
|---|---|---|
| **tether-relay** | [`relay/`](relay/) | The server (Elixir): one process per room, WebSockets, optional Postgres persistence |
| **tether-client** | [`client/`](client/) | The Rust client, native (tokio) and WASM |
| **loro** (Hex) | [`bindings/loro_elixir/`](bindings/loro_elixir/) | Elixir bindings for Loro via a Rustler NIF, used by the relay |
| compat tests | [`tests/compat/`](tests/compat/) | The Rust client against a running relay |

## How it works

A client asks the relay for a room (`PUT /actors`), then opens a WebSocket to
it (`GET /gateway/{actor_id}/websocket/`). On the socket:

- `%LOR<binary>`: a Loro update. The relay merges it into the room's
  document and forwards it to the room's other clients; a new client gets the
  current snapshot first.
- `%EPH<json>`: an ephemeral message (presence, cursors, custom broadcasts),
  forwarded but never stored.

Rooms live in memory, are compacted to snapshots periodically, and are saved
to Postgres when `DATABASE_URL` is set. Connections, message size and rate
are limited per room. (The protocol keeps compatibility with RivetKit's actor
resolution flow, where it started.)

## Quick start

```sh
cd relay
mix deps.get
mix run --no-halt          # ws://localhost:6420, in memory
```

See [`relay/README.md`](relay/README.md) for configuration and deployment,
and [`client/`](client/) for the Rust API.

## Development

```sh
cargo test                                    # client
(cd relay && mix test)                        # relay
(cd bindings/loro_elixir && mix test)         # bindings
cargo test -p tether-compat-tests -- --ignored  # client against a relay on :6420
```

## License

MIT
