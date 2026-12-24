# tether

Real-time sync for [Loro](https://loro.dev) CRDT documents: a small relay
server and clients that keep a shared document in step across machines,
people and the agents working for them.

| Part | Path | What it is |
|---|---|---|
| **tether-relay** | [`relay/`](relay/) | The server (Elixir): one process per room, WebSockets, optional Postgres persistence |
| **tether-client** | [`client/`](client/) | The Rust client, native (tokio) and WASM, and the `tether` command |
| **loro** (Hex) | [`bindings/loro_elixir/`](bindings/loro_elixir/) | Elixir bindings for Loro via a Rustler NIF, used by the relay |
| compat tests | [`tests/compat/`](tests/compat/) | The Rust client against a running relay |
| agent skill | [`skills/tether/`](skills/tether/) | Teaches coding agents to share state through a room |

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
resolution flow, where it started.) The relay and the clients use Loro 1.20,
pinned exactly so that both ends encode the same way.

## Quick start

```sh
cd relay
mix deps.get
mix run --no-halt          # ws://localhost:6420, in memory
```

See [`relay/README.md`](relay/README.md) for configuration and deployment,
and [`client/`](client/) for the Rust API.

## The `tether` command

For scripts and coding agents, which can run a command but not hold a
connection open:

```sh
cargo install --path client --features cli

export TETHER_RELAY_URL=http://127.0.0.1:6420
tether put team claims.AIML-171 '{"by": "mz2", "since": "2026-12-24"}'
tether get team claims
tether delete team claims.AIML-171
tether watch team claims          # JSON lines, one per change
```

A room's top-level keys are Loro root maps and paths are dot-separated.
JSON objects are stored as Loro's mergeable maps, so writers changing
different fields, or creating the same path at once, all keep their changes.

## Coding agents

[`skills/tether/SKILL.md`](skills/tether/SKILL.md) is a skill for coding
agents (Claude Code and others that read skills): it sets out where an agent
publishes what it is doing (`agents.<host>.<terminal>`), how it claims a work
item before starting (`claims.<item>`), and how to answer "what is everyone
working on?". Copy it into the agent's skills folder, e.g.
`~/.claude/skills/tether/`, and set `TETHER_RELAY_URL` and `TETHER_ROOM`.

The first target is agents run through Herdr (herdr-core),
where each terminal has an id (`HC_TERMINAL_ID`) and agents on several
machines work for one person; the same room then spans the team.

## Development

```sh
cargo test                                    # client
(cd relay && mix test)                        # relay
(cd bindings/loro_elixir && mix test)         # bindings
cargo test -p tether-compat-tests -- --ignored  # client against a relay on :6420
```

## License

MIT
