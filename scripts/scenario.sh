#!/usr/bin/env bash
# Batch scenario: controls running nodes through their REST APIs.
# Start the nodes (and the collector) first, then run this script.
#
# Usage: scripts/scenario.sh <node> [<node> ...]
#   e.g. scripts/scenario.sh 127.0.0.1:8081 127.0.0.1:8082
# The computation starts on the leader the first node knows (only the
# leader accepts POST /compute); the first node starts the snapshots.
# Environment: N (board size, default 8), SNAPSHOTS (default 3), PAUSE
# (seconds between snapshots, default 2).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 1 "$@"
NODES=("$@")
N=${N:-8}
SNAPSHOTS=${SNAPSHOTS:-3}
PAUSE=${PAUSE:-2}
INITIATOR=${NODES[0]}

step "status before"
status_all "${NODES[@]}"
mark_logs

step "compute n=$N on the leader (asked $INITIATOR)"
compute "$INITIATOR" "$N" || die "computation not started"

for _ in $(seq "$SNAPSHOTS"); do
  sleep "$PAUSE"
  step "snapshot on $INITIATOR (next free ID)"
  call POST "$INITIATOR" /snapshot || info "snapshot refused"
done

sleep "$PAUSE"
step "status after"
status_all "${NODES[@]}"
show_logs "msg=(SNAPSHOT_COMPLETE|TERMINATION_DETECTED)"
