#!/usr/bin/env bash
# Batch scenario: controls running nodes through their REST APIs.
# Start the nodes (and the collector) first, then run this script.
#
# Usage: scripts/scenario.sh <node> [<node> ...]
#   e.g. scripts/scenario.sh 127.0.0.1:8081 127.0.0.1:8082
# The computation and the snapshots start on the first node (any node
# accepts POST /compute).
# At the end it waits for the termination and checks the total on every
# node. Environment: N (board size, default 8), SNAPSHOTS (default 3),
# PAUSE (seconds between snapshots, default 2), TIMEOUT.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 1 "$@"
NODES=("$@")
N=${N:-8}
WANT=$(expected "$N")
SNAPSHOTS=${SNAPSHOTS:-3}
PAUSE=${PAUSE:-2}
INITIATOR=${NODES[0]}

step "status before"
status_all "${NODES[@]}"
mark_logs

step "compute n=$N on $INITIATOR"
compute "$INITIATOR" "$N" || die "computation not started"

for _ in $(seq "$SNAPSHOTS"); do
  sleep "$PAUSE"
  step "snapshot on $INITIATOR (next free ID)"
  call POST "$INITIATOR" /snapshot || info "snapshot refused"
done

# terminated_all succeeds when every node has the computation ended
# with the expected total.
terminated_all() {
  local node st
  for node in "${NODES[@]}"; do
    st=$(get "$node" /status)
    [ "$(field terminated <<<"$st")" = "true" ] && [ "$(field totalSolutions <<<"$st")" = "$WANT" ] || return 1
  done
}

step "wait for the end: $WANT solutions on every node"
wait_log "TERMINATION_DETECTED" "msg=TERMINATION_DETECTED"
wait_until "every node terminated with $WANT" terminated_all
step "status after"
status_all "${NODES[@]}"
show_logs "msg=(SNAPSHOT_COMPLETE|TERMINATION_DETECTED)"
info "total $WANT on every node: OK"
