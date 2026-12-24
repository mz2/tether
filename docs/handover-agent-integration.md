# Handover: tether for coding agents

Where the agent-oriented work on tether stands, and what is next. For the
project itself see [README.md](../README.md); for how to work on it,
[AGENTS.md](../AGENTS.md).

## The goal

Coding agents (Claude Code, Codex, OpenCode and others) working for several
people, across several machines, share one live picture: what each agent is
doing, who has taken which work item, and what the next person should know.
That avoids two agents taking the same task and lets anyone ask "what is
everyone working on?".

The first target is agents run through Herdr's herdr-core (`hc`), where each
terminal has an id (`HC_TERMINAL_ID`) and `hc-projects` already gathers each
machine's agents, worktrees, PRs and Jira items into a per-machine status.
tether is the shared, multi-person layer above that.

## What exists

**The `tether` command** (`client/src/bin/tether.rs`, built with
`--features cli`). Agents cannot hold a connection open, so this is how they
reach a room:

- `tether get ROOM [PATH]`, `put ROOM PATH JSON`, `delete ROOM PATH`,
  `watch ROOM [PATH]` (JSON lines, one per change).
- A room's top-level keys are Loro root maps; a path is dot-separated keys.
- JSON objects are stored as Loro **mergeable maps**, so two writers creating
  the same path at once both keep their entries (without them one silently
  disappears). Replacing a value with a map starts the map empty (mergeable
  maps are identified by path, so an old one would come back with its fields).
- Output is JSON, errors go to stderr, `get` exits 1 when nothing is at the
  path. Scripts depend on all three.
- `--relay` / `TETHER_RELAY_URL` (default `http://127.0.0.1:6420`).

**The skill** (`skills/tether/SKILL.md`) teaches agents the conventions:

| Path | Holds |
|---|---|
| `agents.<host>.<terminal>` | one entry per agent session: person, repo, branch, task (one line), `status` (`working`/`blocked`/`review`/`done`/`idle`), item, PR, `updated` |
| `claims.<work item>` | who has taken an item (`by`, `agent`, `since`, `why`) |
| `notes.<work item>` | what the next person on it should know |

It tells agents to read a claim before starting, claim and publish their
entry, update `status` as they go, release and leave notes when done, and
never put secrets, tokens or terminal output in a room. Rooms come from
`TETHER_ROOM`.

**Tests.** `client/tests/cli.rs` runs the command against a relay (round
trips, replacement, concurrent creation of one path, delete and exit codes,
`watch`, bad paths). `tests/compat/` covers the protocol.
`tests/loro-versions/` checks Loro 1.10 and 1.20 together.

## Decisions so far

- **Mergeable maps stay.** They need Loro 1.20 on every client that reads the
  room; 1.10 misreads them (see the README's Compatibility section). Rooms
  the command writes to are kept apart from rooms 1.10 apps read (Orbiter's),
  so this does not bite. The alternative, flattening paths into single keys
  of a root map, would work with any Loro 1.x but lose per-field merging and
  real nesting; not needed while the rooms are separate.
- **Rooms hold summaries.** No secrets, no transcripts, no terminal output:
  the relay has no authentication.
- **Claims are advisory.** Two agents can claim at the same moment; the skill
  has them read the claim back and back off if the `agent` is not theirs.
  There is no locking in the relay, by design.

## Not done yet

In rough order:

1. **A relay the team can reach, with authentication.** The relay has none,
   so it needs a private network or an authenticating proxy in front (e.g.
   oauth2-proxy against a company or GitHub identity). Decide where it runs.
   With people from one organisation sharing rooms, check what may be put in
   them under its data rules.
2. **Install the command and the skill on agents' machines.** Package the
   command (a Nix package, `cargo install`, or release binaries), copy
   `skills/tether/` into each agent's skills folder, and set
   `TETHER_RELAY_URL` and `TETHER_ROOM` (for herdr-core users, alongside the
   rest of their agent configuration).
3. **Publish from `hc-projects`.** It already knows every agent session per
   machine (status, task, repo, branch, PR, idle time). A `hc-projects`
   command (or a step in its status sync) that writes those as
   `agents.<host>.<terminal>` entries keeps the room current without relying
   on each agent to remember. Agents would then only manage claims and notes.
4. **Show the room in Herdr.** The projects mod could read the room through
   `tether get` / `tether watch` (mods can run commands but not hold
   connections) and show teammates' agents and claims beside the local ones.
5. **Presence and staleness.** Entries carry `updated`; nothing expires them.
   Either the publisher clears its own entries when a session ends, or
   readers treat entries older than a day as stale (the skill does the
   latter when summarising). Ephemeral presence (`%EPH`) exists in the
   protocol but the command does not expose it.
6. **The team work map.** The Jira-and-PR "lines of work" map built by
   `hc-projects jira map` is per person today. Publishing each person's map
   to a room, and letting teammates confirm or reject the LLM-inferred
   relations there, would make it a team map.

## Known gaps in the code

- `SyncClient` in `client/src/client.rs` does not apply incoming updates to
  the room's document: its receive loop has placeholders ("Handle in room
  handle"). The command and the compatibility tests use the transport
  directly instead. Finishing `SyncClient` would give long-running Rust
  clients (a daemon publishing for `hc-projects`, say) a proper API.
- The command connects, reads the room, makes one change and closes: fine
  for agents, wasteful for anything writing often. A long-running publisher
  should keep one connection (see the previous point).
- `put` sends an update with no acknowledgement from the relay (the protocol
  has none); it waits 300 ms before closing.

## Working on it

```sh
cargo build -p tether-client --features cli
(cd relay && mix deps.get && PORT=6420 mix run --no-halt) &
cargo test -p tether-client --features cli --test cli -- --ignored
cargo test -p tether-compat-tests -- --ignored --test-threads=1
```

Keep `skills/tether/SKILL.md` in step with any change to the command, the
paths or the conventions. Loro is pinned exactly in two places, with its
internal crates; AGENTS.md has the procedure for changing it.
