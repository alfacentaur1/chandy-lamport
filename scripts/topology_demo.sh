#!/usr/bin/env bash
# Topology change demo. Starting from all given nodes running, the nodes
# are removed from the last one on, alternating POST /leave and POST
# /kill, down to the first one; then they are added back in the reverse
# order: a killed node with POST /revive, a node that left (its process
# has ended) is started again alone and joins with POST /join. After
# every step a computation runs and must end with the right total.
#
# Usage: scripts/topology_demo.sh <node> <node> [...]
#   e.g. scripts/topology_demo.sh 127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083 127.0.0.1:8084 127.0.0.1:8085
# The first node is never removed; the computations start on the leader
# it knows (only the leader accepts POST /compute), and it is the node
# the others join through. Restarting a node that left needs
# bin/node (scripts/run.sh builds it) and AMQP_URL (exported or in .env),
# and works for nodes of this machine. Environment: N (board size,
# default 6), TIMEOUT (seconds per wait, default 600).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 2 "$@"
NODES=("$@")
FIRST=${NODES[0]}
N=${N:-6}
WANT=$(expected "$N")
declare -A HOW # node -> how it was removed: leave or kill
LIVE=("${NODES[@]}")

if [ -z "${AMQP_URL:-}" ] && [ -f .env ]; then
  set -a; . ./.env; set +a
fi

# members_are COUNT succeeds when FIRST knows exactly COUNT members and
# no election is running.
members_are() {
  [ "$(members "$FIRST")" = "$1" ] && [ -n "$(get "$FIRST" /status | field leader)" ]
}

# terminated_all succeeds when every live node has the computation
# ended with the expected total.
terminated_all() {
  local node st
  for node in "${LIVE[@]}"; do
    st=$(get "$node" /status)
    [ "$(field terminated <<<"$st")" = "true" ] && [ "$(field totalSolutions <<<"$st")" = "$WANT" ] || return 1
  done
}

# compute_check runs one computation on the leader FIRST knows and
# checks the total.
compute_check() {
  info "live nodes (${#LIVE[@]}): ${LIVE[*]}"
  mark_logs
  wait_until "/compute accepted by the leader" compute "$FIRST" "$N"
  wait_log "TERMINATION_DETECTED" "msg=TERMINATION_DETECTED"
  wait_until "every live node terminated with $WANT" terminated_all
  status_all "${LIVE[@]}"
  info "total $WANT on ${#LIVE[@]} node(s): OK"
}

# remove_live NODE drops NODE from LIVE.
remove_live() {
  local keep=() n
  for n in "${LIVE[@]}"; do [ "$n" = "$1" ] || keep+=("$n"); done
  LIVE=("${keep[@]}")
}

# start_alone NODE starts the node process again, alone (no neighbors).
start_alone() {
  local name=${1//:/_} exe
  exe=bin/node$(go env GOEXE 2>/dev/null || true)
  [ -x "$exe" ] || die "$exe not found, run scripts/run.sh once to build it"
  [ -n "${AMQP_URL:-}" ] || die "AMQP_URL is not set (export it or put it in .env)"
  "$exe" -id "$1" >>"logs/$name.out" 2>>"logs/$name.err" &
  echo $! >>logs/pids
  info "started $1 again (pid $!)"
  wait_until "API of $1" get_ok "$1"
}
get_ok() { [ -n "$(get "$1" /status)" ]; }

step "start: all ${#NODES[@]} nodes"
wait_until "${#NODES[@]} members" members_are "${#NODES[@]}"
compute_check

# Remove from the last node to the second one.
how=leave
for ((i = ${#NODES[@]} - 1; i >= 1; i--)); do
  node=${NODES[$i]}
  step "remove $node with /$how"
  mark_logs
  call POST "$node" "/$how" || die "/$how failed"
  HOW[$node]=$how
  remove_live "$node"
  wait_until "${#LIVE[@]} member(s)" members_are "${#LIVE[@]}"
  show_logs "msg=(KILLED|LEAVE_START|NODE_DOWN|NODE_LEFT|ROLLBACK_START|LEADER_ELECTED)"
  compute_check
  [ $how = leave ] && how=kill || how=leave
done

# Add them back in the reverse order.
for ((i = 1; i < ${#NODES[@]}; i++)); do
  node=${NODES[$i]}
  mark_logs
  if [ "${HOW[$node]}" = kill ]; then
    step "add $node back with /revive?via=$FIRST"
    call POST "$node" "/revive?via=$FIRST" || die "/revive failed"
  else
    step "add $node back: start it alone, then /join?via=$FIRST"
    start_alone "$node"
    call POST "$node" "/join?via=$FIRST" || die "/join failed"
  fi
  LIVE+=("$node")
  wait_until "${#LIVE[@]} members" members_are "${#LIVE[@]}"
  show_logs "msg=(REVIVED|JOIN_SENT|NODE_JOINED|JOINED|EDGE_ADDED)"
  compute_check
done

step "done: every step ended with $WANT solutions"
status_all "${NODES[@]}"
