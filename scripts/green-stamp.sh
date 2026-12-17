#!/usr/bin/env bash
# green-stamp.sh — tree-exact green stamps for the local release gates.
#
#   begin <name>   record the working-tree hash in .<name>-tree-start, before
#                  the gate runs (the first prerequisite of its make target).
#   write <name>   write .<name>-green.json recording the tree hash taken at
#                  begin, HEAD commit, ModuleVersion, and a UTC timestamp.
#                  Refuses when the tree now differs from the one at begin:
#                  the gate then tested bytes that are not all in one tree.
#   check <name>   recompute the working-tree hash and compare it to the
#                  stamp; exit 0 (✓) on match, 1 (✗) on mismatch or missing.
#
# The tree hash is computed in a throwaway index: it hashes the *current
# content* of every file in the index (staged or not), read from disk,
# without touching the working tree or the real index. A clean tree gives
# HEAD's tree. CAVEAT: untracked files are not in the index, so a
# brand-new file that was never `git add`ed does not change the hash. That is
# acceptable for the release flow (everything ships staged in the release
# commit), but it means "check" cannot detect an untracked-only change.
#
# Used by the Makefile: `make test` and `make verify-readme` write their
# stamps on green; `make release-check` checks them so a release can prove
# the local gates ran on the exact bytes being released (the cloud smoke
# stamp, keyed by version, already covers the cloud gate).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

usage() {
  echo "usage: $0 {begin|write|check} <name>" >&2
  exit 2
}

[[ $# -eq 2 ]] || usage
cmd="$1"
name="$2"
stamp=".$name-green.json"
start=".$name-tree-start"

tree_hash() {
  # Hash every file the index tracks from its bytes on disk, in a throwaway
  # index with no stat cache. `git stash create` trusted the stat cache: in
  # the v2.34.2 release it returned nothing right after the version bump, so
  # the test stamp recorded the tree before the bump.
  # Runs in the $(...) subshell, so the trap removes the index on any exit.
  # Not local: the trap reads it after the function has returned.
  GS_INDEX="$(mktemp "${TMPDIR:-/tmp}/green-stamp-index.XXXXXX")"
  trap 'rm -f "$GS_INDEX" "$GS_INDEX.lock"' EXIT
  rm -f "$GS_INDEX"
  # set -e does not reach into $(...), so each step fails on its own: a
  # file that cannot be read must not give a stamp for the empty tree.
  git ls-files -z | GIT_INDEX_FILE="$GS_INDEX" git update-index --add --remove -z --stdin || exit 1
  local tree
  tree="$(GIT_INDEX_FILE="$GS_INDEX" git write-tree)" || exit 1
  # Removed here too: bash may exec the last command of a $(...) subshell
  # in place, and then the EXIT trap never runs.
  rm -f "$GS_INDEX"
  echo "$tree"
}

case "$cmd" in
  begin)
    tree="$(tree_hash)"
    echo "$tree" >"$start"
    echo "→ $name gate starts on tree $tree"
    ;;
  write)
    tree="$(tree_hash)"
    if [[ ! -f "$start" ]]; then
      echo "✗ $start is missing: run '$0 begin $name' before the gate, so the stamp names the tree the gate started on." >&2
      exit 1
    fi
    began="$(cat "$start")"
    rm -f "$start"
    if [[ "$began" != "$tree" ]]; then
      echo "✗ the tree changed while the '$name' gate ran (tree $began at the start, $tree now): no stamp. Run the gate again on a tree nobody changes." >&2
      exit 1
    fi
    commit="$(git rev-parse HEAD)"
    version="$(grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' internal/version/version.go | head -1)"
    timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '{\n  "gate": "%s",\n  "tree": "%s",\n  "commit": "%s",\n  "version": "%s",\n  "timestamp": "%s"\n}\n' \
      "$name" "$tree" "$commit" "$version" "$timestamp" >"$stamp"
    echo "✓ wrote $stamp (tree $tree)"
    ;;
  check)
    if [[ ! -f "$stamp" ]]; then
      echo "✗ $stamp is missing — the '$name' gate has not passed on this tree." >&2
      exit 1
    fi
    want="$(tree_hash)"
    have="$(sed -n 's/.*"tree"[[:space:]]*:[[:space:]]*"\([0-9a-f]*\)".*/\1/p' "$stamp" | head -1)"
    ts="$(sed -n 's/.*"timestamp"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$stamp" | head -1)"
    if [[ "$have" == "$want" ]]; then
      echo "✓ $name stamp matches the working tree (stamped $ts, tree $want)"
    else
      echo "✗ $name stamp is for tree ${have:-<unparsable>}, but the working tree is $want — the tree changed after the gate ran." >&2
      exit 1
    fi
    ;;
  *)
    usage
    ;;
esac
