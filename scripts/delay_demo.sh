#!/usr/bin/env bash
# Message delay demo: one node sends every message 1000 ms late, so
# snapshots catch boards in channels; no false failure follows.
#
# Usage: scripts/delay_demo.sh <node> <node> [...]
#   e.g. scripts/delay_demo.sh 127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083
# The computation starts on the first node (any node accepts POST
# /compute), the first node starts the snapshots,
# the second one is delayed. Environment: N (board size, default 6), DELAY (default
# 1000ms), TIMEOUT (seconds per wait, default 600). Start the nodes first
# (scripts/run.sh).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 2 "$@"
NODES=("$@")
FIRST=${NODES[0]}
SLOW=${NODES[1]}
N=${N:-6}
DELAY=${DELAY:-1000ms}
WANT=$(expected "$N")
REPORTS=()

# keeper prints the leader as FIRST knows it: it answers /snapshot/last.
keeper() { get "$FIRST" /status | field leader; }

# report_of ID prints the report of snapshot ID from the leader, once complete.
report_of() {
  local body
  body=$(get "$(keeper)" /snapshot/last)
  [ "$(field id <<<"$body")" = "$1" ] || return 1
  grep -o '"report":{[^}]*}' <<<"$body"
}

step "status before"
status_all "${NODES[@]}"
mark_logs

step "delay every message sent by $SLOW by $DELAY"
call POST "$SLOW" "/setDelay?send=$DELAY&recv=0s&jitter=0s" || die "setDelay failed"
show_logs "msg=DELAY_SET"

step "compute N=$N on $FIRST (expected total $WANT)"
compute "$FIRST" "$N" || die "computation not started"

step "snapshots until one has boards in channels"
caught=0
while [ $caught -eq 0 ]; do
  out=$(api POST "$FIRST" /snapshot)
  id=$(field snapshot <<<"$out")
  if [ -z "$id" ]; then
    info "snapshot not started: ${out%$'\n'*}"
    sleep 1
    continue
  fi
  TIMEOUT=30 wait_until "snapshot $id" report_of "$id"
  rep=$(report_of "$id")
  REPORTS+=("snapshot $id: $rep")
  info "snapshot $id: $rep"
  [ "$(field inChannels <<<"$rep")" -gt 0 ] && caught=1
  if [ "$(field terminated <<<"$rep")" = "true" ] && [ $caught -eq 0 ]; then
    info "the computation ended before a snapshot caught boards in channels; try a larger N"
    break
  fi
done
show_logs "msg=SNAPSHOT_COMPLETE"

step "delay of $SLOW back to 0"
call POST "$SLOW" "/setDelay?send=0s&recv=0s&jitter=0s" || die "setDelay failed"

step "termination"
wait_log "TERMINATION_DETECTED" "msg=TERMINATION_DETECTED"
total=$(new_logs "msg=TERMINATION_DETECTED" | tail -n 1 | grep -o 'solutions=[0-9]*' | cut -d= -f2)
info "total $total, expected $WANT"
# Every node learns of the end from its next HEARTBEAT_ACK.
all_terminated() {
  local node st
  for node in "${NODES[@]}"; do
    st=$(get "$node" /status)
    [ "$(field terminated <<<"$st")" = "true" ] && [ "$(field totalSolutions <<<"$st")" = "$WANT" ] || return 1
  done
}
wait_until "every node terminated with $WANT" all_terminated
REPORTS+=("final: $(grep -o '"report":{[^}]*}' <<<"$(get "$(keeper)" /snapshot/last)")")

step "no false failures"
downs=$(log_count "msg=NODE_DOWN|msg=LEADER_DOWN")
info "NODE_DOWN / LEADER_DOWN since the start: $downs"
show_logs "msg=NODE_DOWN|msg=LEADER_DOWN"

step "reports"
for r in "${REPORTS[@]}"; do info "$r"; done
status_all "${NODES[@]}"
[ "$total" = "$WANT" ] && [ "$downs" -eq 0 ] && [ $caught -eq 1 ]
