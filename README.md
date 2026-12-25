# tether

Real-time sync for [Loro](https://loro.dev) CRDT documents.

tether keeps one Loro document per room in step across everyone connected:
a small relay server holds each room, and clients send it their changes and
receive everyone else's. Edits merge without conflicts, so any number of
clients can write to the same room at once, and a client that joins late (or
comes back) gets the room as it is now.

It is application-agnostic: the relay never looks inside the document. Uses
so far:

- **Collaborative apps.** [Orbiter](https://orbiter.audio), a music app,
  shares a session's instruments and settings between players in real time,
  from native apps and the browser (the Rust client builds for both).
- **Scripts and coding agents.** The `tether` command reads and writes a
  room as JSON, for programs that cannot hold a connection open; a skill
  in `skills/` uses it to let coding agents on different machines say what
  they are working on and avoid taking the same task.

## Quick start

Start a relay (needs Elixir and a Rust toolchain):

```sh
cd relay
mix deps.get
BIND_IP=127.0.0.1 mix run --no-halt   # http://localhost:6420, rooms in memory
```

Read and write a room with the `tether` command:

```sh
cargo install --path client --features cli

tether put demo session.settings '{"tempo": 92, "scale": "dorian"}'
tether get demo session           # {"settings": {"tempo": 92, "scale": "dorian"}}
tether watch demo session         # one JSON line per change
tether delete demo session.settings
```

`--relay URL` or `TETHER_RELAY_URL` points it at another relay.

## Architecture

```mermaid
flowchart LR
  subgraph clients
    A[tether command]
    B[Rust app<br/>tether-client]
    C[Browser<br/>tether-client, WASM]
  end
  subgraph relay[tether-relay]
    R[Router<br/>Plug + Bandit] --> W[WebSocket handler]
    W --> RM[Room process<br/>one per room]
    RM --> N[Loro document<br/>Rustler NIF]
  end
  RM -. snapshots .-> P[(Postgres<br/>optional)]
  A & B & C -- "PUT /actors<br/>then WebSocket" --> R
```

**The relay** (`relay/`, Elixir) is a router and one process per room. A
client first asks for a room by name (`PUT /actors`); the relay derives a
stable id from the name, starts the room's process if it is not running, and
returns the id. The client then opens a WebSocket to
`/gateway/{id}/websocket/`. The room process holds the room's Loro document
(in Rust, through the Elixir bindings), the connected clients and their
presence. Rooms are supervised independently: one failing does not affect
the others.

**The protocol** is two kinds of WebSocket message, told apart by a
four-byte prefix:

| Prefix | Payload | The relay |
|---|---|---|
| `%LOR` | a Loro update (binary) | merges it into the room's document, forwards it to the room's other clients, and schedules a save |
| `%EPH` | JSON | forwards it, never stores it: presence, cursors, custom broadcasts. `{"type": "presence", "data": ...}` also updates the sender's entry in the participants list |

On joining, a client receives `{"type": "joined", "actor_id": ...}`, then the
room's current state as one `%LOR` snapshot (if the room has any), then
`{"type": "participantsChanged", ...}`, which is sent to everyone whenever
someone joins, leaves or changes presence. Updates are not echoed to their
sender.

**State** lives in memory. With `DATABASE_URL` or `TETHER_DATABASE_FILE` set, each room's snapshot is
saved to Postgres shortly after changes (debounced) and loaded when the room
starts again. Rooms compact their document to a snapshot every few minutes
and stop after an hour without activity.

**Limits** per room: connections (8), message size (256 KiB) and messages per
second per client (60), all configurable.

**The clients.** `tether-client` (`client/`, Rust) resolves rooms and speaks
the protocol, natively (tokio) or in the browser (WASM). The `tether` command
is built on it for scripts and agents, which can run a command but cannot
hold a connection open: a room's top-level keys are Loro root maps, a path is
dot-separated keys (`session.settings`), and JSON objects are stored as Loro's
mergeable maps, so writers changing different fields, or creating the same
path at the same moment, all keep their changes.

## Repository

| Path | What |
|---|---|
| `relay/` | tether-relay, the server (Elixir: Plug, Bandit, Postgrex) |
| `client/` | tether-client, the Rust client, and the `tether` command (`--features cli`) |
| `bindings/loro_elixir/` | `loro`, Elixir bindings for Loro (Rustler NIF), used by the relay |
| `tests/compat/` | the Rust client against a running relay: the wire protocol end to end |
| `skills/tether/` | a skill that teaches coding agents to share state through a room |

## Compatibility

The relay and the clients pin one Loro version, 1.20; Orbiter's deployed
apps were built on 1.10, as tether was until it moved. `tests/loro-versions/`
checks the two together:

- **Documents** (`run.sh`): a document with every kind of content, written
  by either version over several commits, reads the same in the other, as a
  snapshot and as a full update history; concurrent edits made in each
  version merge to the same result whichever version merges them; and each
  version can continue and re-snapshot what the other wrote.
- **Over the wire** (`relay.sh`): the 1.10 client's tests against a 1.20
  relay, and the 1.20 client's and the `tether` command's against a 1.10
  relay.

All of these pass, with one exception: **Loro 1.10 cannot read mergeable
maps**, which 1.20 added and the `tether` command uses for JSON objects.
1.10 imports them without an error but sees binary values where the maps
should be and their contents under internal names. The relay does not
interpret documents, so this only matters when a 1.10 client reads a room
something like the `tether` command has written to: keep such rooms apart
from 1.10 clients until those are upgraded.

## Configuration

The relay reads its settings from the environment:

| Variable | Default | |
|---|---|---|
| `PORT` | `6420` | |
| `BIND_IP` | all interfaces | Literal IP to listen on, e.g. `127.0.0.1` for local use |
| `DATABASE_URL` | none | Postgres connection URL |
| `TETHER_DATABASE_FILE` | none | Alternative to `DATABASE_URL` for file-based credentials and verified PostgreSQL TLS |
| `CORS_ORIGINS` | none | browser origins allowed besides localhost, comma-separated; `https://*.example.com` matches subdomains |
| `ROOM_MAX_CONNECTIONS` | `8` | |
| `ROOM_MAX_MESSAGE_SIZE` | `262144` | bytes |
| `ROOM_RATE_LIMIT_WINDOW_MS` / `ROOM_RATE_LIMIT_MAX_MESSAGES` | `1000` / `60` | per client |
| `ROOM_TTL_MS` | `3600000` | a room stops this long after its last activity |
| `ROOM_COMPACTION_INTERVAL_MS` | `300000` | |
| `SAVE_DEBOUNCE_MS` | `2000` | |

There is a Dockerfile (build from the repository root:
`docker build -f relay/Dockerfile .`), a Docker Compose file with an optional
Postgres, and a Fly.io example. See [`relay/README.md`](relay/README.md).

For private Kubernetes deployments, the [Tether Juju charm](charm/README.md)
runs one relay with application authentication and a PostgreSQL relation.

> **By default the relay has no authentication.** Anyone who can reach it and
> knows or guesses a room name can read and write that room. Keep it private.
> Never put secrets, credentials or sensitive data in a room.

To protect a dedicated relay, configure an application credential as described
in [the relay guide](relay/README.md#application-credentials). The native CLI
accepts `--credentials-file` or `TETHER_CREDENTIALS_FILE`. One credential grants
read and write access to **all rooms on that relay**.

## Using it with coding agents

[`skills/tether/SKILL.md`](skills/tether/SKILL.md) is a skill for coding
agents. It sets out where an agent publishes what it is doing
(`agents.<host>.<terminal>`), how it claims a work item before starting
(`claims.<item>`), where it leaves notes, and how to answer "what is
everyone working on?". Install the `tether` command, copy the skill into the
agent's skills folder (for Claude Code, `~/.claude/skills/tether/`), and set
`TETHER_RELAY_URL` and `TETHER_ROOM`.

Agents only ever put summaries in a room: never secrets, tokens or terminal
output.

Run `scripts/install-agent` to install the command under `~/.local/bin`
and the skill under `~/.agents/skills`. Override `PREFIX` or `SKILLS_DIR`
for another destination. This leaves relay and room selection to you.

Publishers can pipe one JSON value to `tether put ROOM PATH -` or a series
of newline-delimited values to `tether stream ROOM PATH`. The latter keeps
one connection open, replacing that entry and reporting a JSON count after
each send. The relay sends no acknowledgement.

The [agent integration guide](docs/handover-agent-integration.md) covers
private access, optional Herdr publishing, work maps and data ownership.

## Development

```sh
cargo test                                         # client
(cd relay && mix test)                             # relay
(cd bindings/loro_elixir && mix test)              # bindings

# end to end, with a relay running on :6420:
cargo test -p tether-compat-tests -- --ignored --test-threads=1
cargo test -p tether-client --features cli --test cli -- --ignored
```

Contributing, by people or agents: see [AGENTS.md](AGENTS.md).

## License

MIT
