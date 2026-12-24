#!/usr/bin/env bash
# Loro 1.10 <-> 1.20: can each version read, merge with and continue what the
# other wrote? One program (xv.rs) built against each version (v1_10, v1_20);
# they pass documents to each other as files.
#
#   tests/loro-versions/run.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

for v in v1_10 v1_20; do (cd "$here/$v" && cargo build -q --locked); done
xv() { "$here/$1/target/debug/xv" "${@:2}"; }
pass=0
ok() { pass=$((pass + 1)); printf '  ok  %s\n' "$*"; }

echo "Reading each other's documents (snapshot and full update history):"
for w in v1_10 v1_20; do
  xv "$w" write "$work" "doc-$w"
  for r in v1_10 v1_20; do
    xv "$r" read "$work" "doc-$w"
    ok "$w writes, $r reads"
  done
done

echo "Concurrent edits from one base, merged by each version:"
for base in v1_10 v1_20; do
  xv v1_10 fork "$work" "doc-$base" "fork-$base-a" 1
  xv v1_20 fork "$work" "doc-$base" "fork-$base-b" 2
  for m in v1_10 v1_20; do
    xv "$m" merge "$work" "doc-$base" "fork-$base-a" "fork-$base-b" "merged-$base-$m"
  done
  cmp -s "$work/merged-$base-v1_10.json" "$work/merged-$base-v1_20.json" \
    || { echo "  FAIL merges of $base's document differ between versions"; diff "$work/merged-$base-v1_10.json" "$work/merged-$base-v1_20.json"; exit 1; }
  ok "base by $base, a 1.10 and a 1.20 edit: both versions merge to the same document"
done

echo "Continuing a document the other version wrote:"
for w in v1_10 v1_20; do
  for r in v1_10 v1_20; do
    [ "$w" = "$r" ] && continue
    xv "$r" grow "$work" "doc-$w"
    ok "$r edits on from $w's snapshot and snapshots it again"
  done
done

echo "Mergeable maps (written by 1.20, as the tether command does):"
xv v1_20 mergeable "$work" mergeable
xv v1_20 read "$work" mergeable
ok "1.20 reads its own"
if xv v1_10 read "$work" mergeable 2>"$work/err"; then
  ok "1.10 reads them"
else
  echo "  NOTE 1.10 cannot read 1.20's mergeable maps:"
  sed 's/^/       /' "$work/err" | head -3
fi

echo "$pass checks passed"
