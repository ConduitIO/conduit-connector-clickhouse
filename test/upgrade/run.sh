#!/usr/bin/env bash
# Upgrade check from v0.1.0, the last release whose source opens (v0.1.1 fails
# at Open). Position format version 1 changes to version 2 in v0.2.0.
#
#   CLICKHOUSE_URL=clickhouse://default:password@localhost:9000/default test/upgrade/run.sh [tag]
#
# Phase 1 checks the tag out in a temporary git worktree, copies
# phase1_v010_test.go.txt into it and runs it: the old source reads two tables
# and stops mid-snapshot and during change capture, and its positions go to a
# fixture file. Phase 2 runs TestUpgrade_FromV010 in this tree, which resumes
# from those positions. The working tree is not touched.
set -euo pipefail

tag="${1:-v0.1.0}"
: "${CLICKHOUSE_URL:?set CLICKHOUSE_URL}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
wt="$(mktemp -d "${TMPDIR:-/tmp}/ch-upgrade.XXXXXX")"
fixture="$(mktemp "${TMPDIR:-/tmp}/ch-upgrade-fixture.XXXXXX")"
trap 'git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"; rm -f "$fixture"' EXIT

git -C "$repo" worktree add --detach "$wt" "$tag" >/dev/null
cp "$here/phase1_v010_test.go.txt" "$wt/source/iterator/upgrade_phase1_test.go"

export CLICKHOUSE_UPGRADE_FIXTURE="$fixture"

echo "== phase 1: $tag"
(cd "$wt" && go test -count=1 -run '^TestUpgradePhase1_V010$' -v ./source/iterator/)

echo "== phase 2: $(git -C "$repo" describe --tags --always --dirty)"
cd "$repo"
go test -count=1 -race -run '^TestUpgrade_FromV010$' -v ./source/iterator/
