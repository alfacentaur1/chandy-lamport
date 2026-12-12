#!/usr/bin/env bash
# DEMO: make the system healthy again: unfreeze, delays 0, revive killed nodes, start missing ones (--hard: start anew)
# FAQ: -
# TIME: ~10 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "99 reset to 5 healthy nodes" "-"

if [ "${1:-}" != "--hard" ]; then
  say "repair in place"
  [ -z "$DEMO_VM" ] || vms_up
  brokers_up
  rm -f "$DEMO_STATE"
  # restore waits until the system is healthy, which includes the end of
  # a running computation.
  if [ -n "$(live_nodes)" ] && (restore); then
    show_neighbors
    check "healthy: one leader ($(leader)), ${#IDS[@]} members" healthy
    exit 0
  fi
  info "repair failed: starting anew"
fi
say "start anew"
stop_nodes
"$(dirname "$0")/00_start.sh"
