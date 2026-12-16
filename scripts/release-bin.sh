#!/usr/bin/env bash
# release-bin.sh: put the released clavesa in bin/clavesa.
#
# In clavesa-dev, bin/clavesa is what the nightly jobs of clavesa.dev and
# the other sites run from cron (site/analytics/run-analytics.sh puts bin/
# first on PATH; the others point CLAVESA at it). So it holds a release and
# nothing else: dev builds go to bin/dev/clavesa (Makefile, DEV_BIN), and
# this script is the only writer of bin/clavesa.
#
# It builds REF (default: the latest "Release vX.Y.Z" commit) in a clean
# temporary worktree, so uncommitted or unreleased work in this tree never
# reaches the binary, checks that the build prints the version of REF, and
# swaps it in with one rename. It refuses:
#   - a REF whose subject is not "Release vX.Y.Z" with the X.Y.Z of its own
#     version.go: any other commit can print a released version too;
#   - a version whose tag is not on the public repo yet: the tag push is
#     the publish moment (CLAUDE.md, release step 9), and the nightly jobs
#     move only after it.
#
# Run with `make release-bin`, after the tag push.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

REF="${REF:-$(git log --grep='^Release v[0-9]' -1 --format=%H)}"
[[ -n "$REF" ]] || { echo "✗ no \"Release vX.Y.Z\" commit found" >&2; exit 1; }
REF="$(git rev-parse --verify --quiet "$REF^{commit}")" || { echo "✗ REF is not a commit" >&2; exit 1; }
WANT="$(git show "$REF:internal/version/version.go" | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -1)"
SUBJECT="$(git log -1 --format=%s "$REF")"
echo "→ release-bin: $(git log -1 --format=%h "$REF") $SUBJECT ($WANT)"
if [[ "$SUBJECT" != "Release $WANT" ]]; then
  echo "✗ $(git log -1 --format=%h "$REF") is not a release commit: its subject must be 'Release $WANT'; bin/clavesa unchanged" >&2
  exit 1
fi
PUBLIC_REMOTE="${CLAVESA_PUBLIC_REMOTE:-https://github.com/vesahyp/clavesa.git}"
if ! git ls-remote --exit-code --tags "$PUBLIC_REMOTE" "refs/tags/$WANT" >/dev/null 2>&1; then
  echo "✗ tag $WANT is not on $PUBLIC_REMOTE yet: push it first (release step 9); bin/clavesa unchanged" >&2
  exit 1
fi

WT="$(mktemp -d "${TMPDIR:-/tmp}/clavesa-release-bin.XXXXXX")"
cleanup() {
  git -C "$REPO_ROOT" worktree remove --force "$WT" >/dev/null 2>&1 || true
}
trap cleanup EXIT

git worktree add --quiet --detach "$WT" "$REF"
# The calling make's CLAVESA_BIN must not leak into the worktree's make.
(cd "$WT" && env -u CLAVESA_BIN -u MAKEFLAGS -u MAKELEVEL make build) >"$WT.log" 2>&1 || {
  echo "✗ build of $WANT failed; bin/clavesa unchanged. Log: $WT.log" >&2
  exit 1
}

# A release from before release-bin existed builds bin/clavesa; a later one
# builds bin/dev/clavesa, as every dev build in a tree with site/ does.
BUILT="$WT/bin/dev/clavesa"
[[ -x "$BUILT" ]] || BUILT="$WT/bin/clavesa"
GOT="$("$BUILT" --version)"
if [[ "$GOT" != "$WANT" ]]; then
  echo "✗ the build prints '$GOT', not $WANT; bin/clavesa unchanged" >&2
  exit 1
fi

mkdir -p bin
cp "$BUILT" bin/.clavesa.new
mv -f bin/.clavesa.new bin/clavesa
rm -f "$WT.log"
echo "✓ bin/clavesa is $(bin/clavesa --version) ($(git log -1 --format=%h "$REF"))"
