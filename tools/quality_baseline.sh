#!/usr/bin/env bash
# Extract the protected scoreboard for the tree that is actually being checked.
set -euo pipefail
dest="$1"
mkdir -p "$dest"
head=$(git rev-parse HEAD)
case "$GITHUB_EVENT_NAME" in
  pull_request)
    # actions/checkout fetches two generations of the PR merge ref.
    base="${BASE_REF:?missing PR base}"
    sha=$(git rev-parse --verify HEAD^1)
    ;;
  merge_group)
    base="${QUEUE_BASE#refs/heads/}"
    sha="${QUEUE_SHA:?missing queue base SHA}"
    # A group can contain several PRs, beyond the shallow checkout.
    [[ -n "$base" && "$sha" =~ ^[0-9a-f]{40}$ ]] || exit 1
    git cat-file -e "$sha^{commit}" 2>/dev/null || git fetch --no-tags --depth=1 origin "$sha"
    ;;
  push|schedule|workflow_dispatch)
    cp baseline/scoreboard-devel.json "$dest/scoreboard-devel.json"
    cp "$dest/scoreboard-devel.json" "$dest/gate.json"
    echo "Scoreboard at $head" | tee -a "$GITHUB_STEP_SUMMARY"
    exit 0
    ;;
  *) echo "::error::Unknown quality event $GITHUB_EVENT_NAME"; exit 1 ;;
esac

# Never fall back to a PR-controlled baseline when the base file is missing.
git show "$sha:baseline/scoreboard-devel.json" > "$dest/scoreboard-devel.json"
topic="${base#devel-}"
gate=scoreboard-devel.json
if [[ "$topic" != "$base" ]] && git cat-file -e "$sha:baseline/scoreboard-$topic-base.json" 2>/dev/null; then
  gate="scoreboard-$topic-base.json"
fi
git show "$sha:baseline/$gate" > "$dest/gate.json"
echo "Scoreboard $gate from $base at $sha for $head" | tee -a "$GITHUB_STEP_SUMMARY"
BASE_REF="$base" BASE_SHA="$sha" bash "$(dirname "$0")/upstream_baseline.sh" scoreboard-devel.json "$dest/upstream-gate.json"
