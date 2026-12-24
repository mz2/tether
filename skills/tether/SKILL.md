---
name: tether
description: Share state with teammates' coding agents through a tether-relay room - publish what this agent is working on, see what other agents (across people and machines, e.g. herdr-core connected harnesses) are doing, and claim or release work items so two agents do not take the same one. Use when starting a task that could overlap with others' work, when a task is done or blocked, or when asked what the team or other agents are working on.
---

# tether: shared state between agents

A tether room is one shared document that every agent on the team can read
and write, merged without conflicts (Loro CRDT, relayed by tether-relay). Use
it to say what you are doing and to check what others are doing, before you
duplicate their work.

The `tether` command does everything. It needs the relay's address, in
`TETHER_RELAY_URL` (ask the user if it is unset), and a room: the team's room
is in `TETHER_ROOM` when set, otherwise ask.

```sh
tether get "$TETHER_ROOM"                    # everything, as JSON
tether get "$TETHER_ROOM" claims             # one part
tether put "$TETHER_ROOM" PATH 'JSON'        # set a value (objects merge per field)
tether delete "$TETHER_ROOM" PATH            # remove it
tether watch "$TETHER_ROOM" claims           # JSON lines as it changes (long-running)
```

Paths are dot-separated keys: the first is a section, the rest name the
entry. `get` exits 1 when nothing is at the path.

## Sections

Keep to these, so every agent can read every other agent's entries.

| Path | Holds |
|---|---|
| `agents.<host>.<terminal>` | One per agent session: what it is doing now |
| `claims.<work item>` | Who has taken a work item (a Jira key like `AIML-171`, a PR like `medic#672`, or a short slug) |
| `notes.<work item>` | Things the next person on that item should know |

`<host>` is the machine name (`hostname -s`); `<terminal>` is the
herdr-core terminal id when you run in one (`$HC_TERMINAL_ID`), otherwise a
short session name. Keys may not contain dots.

### `agents.<host>.<terminal>`

```json
{"person": "mz2", "repo": "canonical/medic", "branch": "fix/bootstrap-probes",
 "task": "Retry truncated SDK downloads in bootstrap", "status": "working",
 "item": "AIML-212", "pr": "canonical/medic#672", "updated": "2026-12-24T18:30:00Z"}
```

`status` is one of `working`, `blocked`, `review`, `done`, `idle`. Give
`task` in one line, as a person would say it. Never put secrets, tokens,
customer data or terminal output in the room: only these summaries.

### `claims.<work item>`

```json
{"by": "mz2", "agent": "theia/t8", "since": "2026-12-24T18:30:00Z", "why": "fixing the probe retry"}
```

## What to do

**Starting work on an item.** Read `claims.<item>` first. If someone else
holds it, stop and tell the user who and since when, rather than starting.
Otherwise claim it and publish your entry:

```sh
item=AIML-212 me="$(hostname -s)/${HC_TERMINAL_ID:-$PPID}"
tether get "$TETHER_ROOM" "claims.$item" || \
  tether put "$TETHER_ROOM" "claims.$item" \
    "{\"by\": \"$USER\", \"agent\": \"$me\", \"since\": \"$(date -u +%FT%TZ)\"}"
tether put "$TETHER_ROOM" "agents.${me/\//.}" \
  "{\"person\": \"$USER\", \"task\": \"...\", \"status\": \"working\", \"item\": \"$item\", \"updated\": \"$(date -u +%FT%TZ)\"}"
```

(Two agents claiming at the same moment can both succeed; the second `get`
after claiming shows whose `agent` won. Check it and back off if it is not
yours.)

**Status changes.** When you become blocked, open a PR, or finish, update
your entry's `status` (and `pr`). One `put` of the whole object replaces it.

**Done or abandoning.** `tether delete "$TETHER_ROOM" "claims.$item"`, set
your entry's `status` to `done` or remove it, and leave anything the next
person needs in `notes.$item`.

**Asked what others are doing.** `tether get "$TETHER_ROOM" agents` and
`claims`, then summarise by person: who is on what, what is blocked, and
what has gone stale (an `updated` more than a day old).
