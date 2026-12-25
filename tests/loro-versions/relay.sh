#!/usr/bin/env bash
# Old and new together over the wire: the client of one tether commit against
# the relay of another, both ways. By default the old side is 88cae40, the
# last commit on Loro 1.10 (what orbiter runs); the new side is this checkout.
#
#   tests/loro-versions/relay.sh [OLD_REF]
#
# Needs Elixir and Rust; uses ports 6420 (new relay) and 6421 (old relay).
set -euo pipefail
new="$(cd "$(dirname "$0")/../.." && pwd)"
old_ref="${1:-88cae40}"
old="$(mktemp -d)/tether-old"
pids=()
cleanup() {
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
  git -C "$new" worktree remove --force "$old" 2>/dev/null || true
}
trap cleanup EXIT

git -C "$new" worktree add --quiet --detach "$old" "$old_ref"

start() { # dir port
  (cd "$1/relay" && mix deps.get >/dev/null && mix compile >/dev/null)
  (cd "$1/relay" && PORT="$2" exec mix run --no-halt >/dev/null 2>&1) &
  pids+=($!)
  for _ in $(seq 1 120); do
    curl -sf "http://127.0.0.1:$2/health" >/dev/null && return 0
    sleep 1
  done
  echo "relay on :$2 did not start" >&2
  exit 1
}
start "$new" 6420
start "$old" 6421

echo "== old client ($old_ref) -> new relay"
(cd "$old" && TETHER_RELAY_URL=http://127.0.0.1:6420 \
  cargo test -q -p tether-compat-tests -- --ignored --test-threads=1)
echo "== new client -> old relay ($old_ref)"
(cd "$new" && TETHER_LEGACY_HEALTH=1 TETHER_RELAY_URL=http://127.0.0.1:6421 \
  cargo test -q -p tether-compat-tests -- --ignored --test-threads=1)
echo "== tether command -> old relay ($old_ref)"
(cd "$new" && TETHER_RELAY_URL=http://127.0.0.1:6421 \
  cargo test -q -p tether-client --features cli --test cli -- --ignored --test-threads=1)
