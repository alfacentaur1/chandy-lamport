#!/usr/bin/env bash
# Kill and revive demo: a node is cut off during the computation, the
# others detect the failure and roll back, the node comes back and the
# computation still ends with the right total.
#
# Usage: scripts/kill_revive.sh <node> <node> <node> [...]
#   e.g. scripts/kill_revive.sh 127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083
# The computation starts on the leader the first node knows (only the
# leader accepts POST /compute), the first node starts the snapshot, the
# third one is killed and revived. Environment: N (board size, default 8),
# TIMEOUT (seconds per wait, default 600). Start the nodes first
# (scripts/run.sh).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 3 "$@"
NODES=("$@")
FIRST=${NODES[0]}
VICTIM=${NODES[2]}
N=${N:-8}
WANT=$(expected "$N")

step "status before"
status_all "${NODES[@]}"
mark_logs

step "compute N=$N on the leader (expected total $WANT)"
compute "$FIRST" "$N" || die "computation not started"
show_logs "msg=COMPUTE_START"

step "snapshot from $FIRST"
out=$(api POST "$FIRST" /snapshot)
info "${out%$'\n'*}"
ID=$(field snapshot <<<"$out")
[ -n "$ID" ] || die "snapshot not started"
wait_log "snapshot $ID complete on the keepers" "msg=SNAPSHOT_COMPLETE .*snapshot=$ID( |$)"

step "kill $VICTIM"
mark_logs
call POST "$VICTIM" /kill || die "kill failed"
show_logs "msg=KILLED"

step "failure detection and rollback (failure timeout 6 s)"
wait_log "NODE_DOWN of $VICTIM" "msg=NODE_DOWN .*node=$(re "$VICTIM")( |$)"
wait_log "ROLLBACK_APPLIED" "msg=ROLLBACK_APPLIED"
show_logs "msg=ROLLBACK_START"

step "revive $VICTIM"
mark_logs
call POST "$VICTIM" /revive || die "revive failed"
show_logs "msg=REVIVED"
wait_log "JOINED of $VICTIM" "msg=JOINED .*node=$(re "$VICTIM")( |$)"
show_logs "msg=NODE_JOINED|msg=EDGE_ADDED"

step "termination"
wait_log "TERMINATION_DETECTED" "msg=TERMINATION_DETECTED"
total=$(new_logs "msg=TERMINATION_DETECTED" | tail -n 1 | grep -o 'solutions=[0-9]*' | cut -d= -f2)
if [ "$total" = "$WANT" ]; then
  info "total $total = expected $WANT: OK"
else
  info "total $total, expected $WANT: WRONG"
fi

step "status of all nodes"
status_all "${NODES[@]}"
[ "$total" = "$WANT" ]
