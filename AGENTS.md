# Contributing to tether

For people and coding agents working on this repository. Read
[README.md](README.md) first for what tether is and how it fits together.

## Layout

| Path | Language | Notes |
|---|---|---|
| `relay/` | Elixir | `TetherRelay`: `router.ex` (HTTP, CORS, room resolution), `websocket_handler.ex`, `room.ex` (one GenServer per room: document, connections, presence, saving, compaction, TTL), `protocol.ex` (`%LOR` / `%EPH` framing), `protections.ex` (limits), `db.ex` (Postgres), `loro_nif.ex` (wraps the bindings) |
| `bindings/loro_elixir/` | Elixir + Rust | The `loro` Hex package. `native/loro_nif/` is a Rustler NIF and its own Cargo workspace |
| `client/` | Rust | `tether-client`: `actor_resolution.rs` (`PUT /actors`), `transport.rs` (native and WASM WebSockets), `client.rs` (higher-level client), `src/bin/tether.rs` (the command) |
| `tests/compat/` | Rust | End-to-end tests of the client against a running relay |
| `skills/tether/` | Markdown | The agent skill; keep it in step with the command |

## Build and test

```sh
cargo build                                    # client
cargo build -p tether-client --features cli    # and the tether command
cargo test                                     # client unit tests, the command's offline tests
(cd bindings/loro_elixir && mix deps.get && mix test)
(cd relay && mix deps.get && mix test)
```

End to end needs a relay running:

```sh
(cd relay && PORT=6420 mix run --no-halt) &
cargo test -p tether-compat-tests -- --ignored --test-threads=1
cargo test -p tether-client --features cli --test cli -- --ignored
```

CI (`.github/workflows/ci.yml`) runs all of this, plus a WASM build of the
client (`cargo check -p tether-client --features wasm --target
wasm32-unknown-unknown`). Run what your change touches before pushing; run
the end-to-end tests for any change to the protocol, the relay's message
handling, the client's transport or the command.

## Rules

**The wire protocol is a contract.** Clients already deployed (orbiter's apps
among them) speak it. Do not change these without a plan for old clients:

- the `PUT /actors` request (`{"name": "room", "key": "[\"<room>\"]"}`) and
  response, and the `/gateway/{actor_id}/websocket/` path;
- the room id derivation in `router.ex` (SHA-256 of the room name, base32,
  24 characters): it is the persistence key, so changing it orphans every
  saved room;
- the `%LOR` and `%EPH` prefixes, and the `joined`, `participantsChanged` and
  `presence` messages;
- the `rivetkit` marker in `GET /health`: clients look for it.

A protocol change comes with a test in `tests/compat/`.

**Both ends use one Loro version.** The relay (through the NIF) and the
client must encode alike, so Loro is pinned exactly in two places, with its
internal crates:

1. `Cargo.toml` (`[workspace.dependencies] loro = "=X.Y.Z"`), then
   `cargo update -p loro-internal --precise X.Y.Z` (and `loro-common`,
   `loro-delta`, `loro-kv-store`): `loro` does not pin these itself, and a
   newer one does not compile against it.
2. `bindings/loro_elixir/native/loro_nif/Cargo.toml`, then the same
   `cargo update` commands in that directory.

Run every test suite after a bump, and `tests/loro-versions/` against the
version clients in the field still run (add a `vX_Y` crate for the new one;
see the README's Compatibility section). Note the bump in
`bindings/loro_elixir/CHANGELOG.md`. Prefer releases at least two weeks old.

**The relay has no authentication.** Do not add features that encourage
putting credentials, tokens or private data in a room, and keep that warning
in the skill and the README.

**The command is for scripts and agents.** Its output is JSON, its errors go to stderr,
and `get` exits 1 when nothing is at the path; keep all three, since scripts
and agents depend on them. Change `skills/tether/SKILL.md` along with any
change to commands, paths or conventions.

## Where tests go

| Change | Test |
|---|---|
| Relay logic (rooms, limits, routing, CORS) | ExUnit in `relay/test/` |
| Bindings | ExUnit in `bindings/loro_elixir/test/` |
| Client internals | unit tests next to the code in `client/src/` |
| The `tether` command | `client/tests/cli.rs` (relay-backed tests are `#[ignore]`d) |
| Anything a client sees over the wire | `tests/compat/tests/relay_compat.rs` |

## Style

- Rust: `cargo fmt`, and `cargo clippy` without new warnings.
- Elixir: `mix format`.
- Comments say why, not what. Doc comments on public items.
- Commit messages: a short summary line in the imperative, then what changed
  and why. One logical change per commit.
