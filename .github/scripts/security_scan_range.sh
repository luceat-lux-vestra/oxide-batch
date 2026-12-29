#!/usr/bin/env bash
# Read-only qualification of the existing advisory scan's event scope.
# Exact PR/noninitial push ranges must never silently become whole-history
# scans. Full history remains limited to actual initial push, schedule, and
# manual events; the caller preserves the existing offline scanner options.
set -euo pipefail

if [ "$#" -ne 5 ]; then
  exit 1
fi
event=$1
pr_base=$2
pr_head=$3
push_before=$4
event_head=$5
zero_sha=0000000000000000000000000000000000000000

commit_available() {
  [[ "$1" =~ ^[0-9a-fA-F]{40}$ ]] &&
    [ "$(git cat-file -t "$1" 2>/dev/null)" = commit ]
}

case "$event" in
  pull_request)
    commit_available "$pr_base" && commit_available "$pr_head" || exit 1
    printf 'range %s %s\n' "$pr_base" "$pr_head"
    ;;
  push)
    commit_available "$event_head" || exit 1
    if [ "$push_before" = "$zero_sha" ]; then
      printf 'full\n'
    else
      commit_available "$push_before" || exit 1
      printf 'range %s %s\n' "$push_before" "$event_head"
    fi
    ;;
  schedule|workflow_dispatch)
    printf 'full\n'
    ;;
  *)
    exit 1
    ;;
esac
