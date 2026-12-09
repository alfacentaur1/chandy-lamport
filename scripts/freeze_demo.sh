#!/usr/bin/env bash
# Freeze demo: a node's process is frozen (SIGSTOP), like a hung machine
# or a cut network, long enough for the others to declare it dead and
# roll back. Then it goes on (SIGCONT) with its old state, which the
# rollback has already given to the others. It must not count that work
# again: the leader fences it, it restarts and joins again, and the
# computation still ends with the right total.
#
# Usage: scripts/freeze_demo.sh <node> <node> [...]
#   e.g. scripts/freeze_demo.sh 127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083
# The computation starts on the first node, the last one is frozen. The
# frozen node must run on this machine (scripts/run.sh). Environment: N
# (board size, default 8), FREEZE (seconds, default 10, more than the
# failure timeout of 6 s), TIMEOUT (seconds per wait, default 600).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 2 "$@"
NODES=("$@")
FIRST=${NODES[0]}
VICTIM=${NODES[$((${#NODES[@]} - 1))]}
N=${N:-8}
FREEZE=${FREEZE:-10}
WANT=$(expected "$N")

PID=$(pgrep -f -- "-id $VICTIM( |\$)" | head -n 1 || true)
[ -n "$PID" ] || die "no process of $VICTIM on this machine"

terminated_all() {
  local node st
  for node in "${NODES[@]}"; do
    st=$(get "$node" /status)
    [ "$(field terminated <<<"$st")" = "true" ] && [ "$(field totalSolutions <<<"$st")" = "$WANT" ] || return 1
  done
}

step "status before"
status_all "${NODES[@]}"
mark_logs

step "compute N=$N on $FIRST (expected total $WANT)"
compute "$FIRST" "$N" || die "computation not started"
wait_until "work on $VICTIM" sh -c "[ \"\$(curl -s http://$VICTIM/status | grep -o '\"pending\":[0-9]*' | cut -d: -f2)\" -gt 1 ]"

step "snapshot on $FIRST, so the rollback has a state to go back to"
call POST "$FIRST" /snapshot
wait_log "SNAPSHOT_COMPLETE" "msg=SNAPSHOT_COMPLETE"

step "freeze $VICTIM (PID $PID) for ${FREEZE}s"
kill -STOP "$PID"
wait_log "failure detected" "msg=NODE_DOWN.*node=$(re "$VICTIM")"
wait_log "rollback" "msg=ROLLBACK_START"
sleep "$((FREEZE > 6 ? FREEZE - 6 : 0))"

step "let $VICTIM go on with its old state"
kill -CONT "$PID"
# FENCED on the victim itself; the leader's FENCED_SENT does not match.
wait_log "$VICTIM fenced" "msg=FENCED .*node=$(re "$VICTIM")( |\$)"
show_logs "msg=(FENCED_SENT|TRANSPORT_(DOWN|UP)|RABBITMQ_(DIS)?CONNECTED|QUEUE_PURGED)"
wait_log "$VICTIM joined again" "msg=NODE_JOINED.*node=$(re "$VICTIM")"

step "the computation ends with $WANT on every node"
wait_until "every node terminated with $WANT" terminated_all
status_all "${NODES[@]}"
info "nothing was counted twice: OK"
