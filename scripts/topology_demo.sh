#!/usr/bin/env bash
# Topology change scenario 5 → 1 → 5. Starting from all given nodes
# running, the nodes are removed from the last one on, alternating POST
# /leave and POST /kill, down to the first one; then they are added back
# in the reverse order: a killed node with POST /revive?via=<first>, a
# node that left (its process has ended) is started again with -join
# <first> on its own machine. After every step the script shows the
# neighbors of every live node (GET /status) and runs a computation that
# must end with the right total on every live node.
#
# Usage: scripts/topology_demo.sh <node> <node> [...]
#   e.g. scripts/topology_demo.sh 127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083 127.0.0.1:8084 127.0.0.1:8085
# The first node is never removed; the computations start on it and it
# is the node the others join through.
#
# A node that left is started on the machine of its ID: on this machine
# with bin/node (scripts/run.sh builds it) and AMQP_URL (exported or in
# .env); on another machine over ssh without a password (SSH_USER=<user>,
# in REMOTE_DIR there, default ~/chandy-lamport with bin/node and .env as
# in docs/DEPLOY.md). With all nodes on this machine no ssh is needed.
# Environment: N (board size, default 5: 10 solutions), TIMEOUT (seconds
# per wait, default 600), LOG_DIR (lib.sh), NODE_FLAGS (flags of the
# restarted nodes, e.g. -v as with run.sh -v).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 2 "$@"
NODES=("$@")
FIRST=${NODES[0]}
N=${N:-5}
WANT=$(expected "$N")
declare -A HOW # node -> how it was removed: leave or kill
LIVE=("${NODES[@]}")

if [ -z "${AMQP_URL:-}" ] && [ -f .env ]; then
  set -a; . ./.env; set +a
fi

# members_are COUNT succeeds when every live node knows exactly COUNT
# members and a leader (no election running).
members_are() {
  local node st
  for node in "${LIVE[@]}"; do
    st=$(get "$node" /status)
    [ "$(members "$node")" = "$1" ] && [ -n "$(field leader <<<"$st")" ] || return 1
  done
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

# show_neighbors prints the neighbors and the leader every live node
# reports in GET /status.
show_neighbors() {
  local node st nbs
  info "neighbors (GET /status):"
  for node in "${LIVE[@]}"; do
    st=$(get "$node" /status)
    nbs=$(grep -o '"neighbors":\[[^]]*\]' <<<"$st" | cut -d: -f2- | tr -d '"[]' | sed 's/,/, /g')
    info "  $node -> ${nbs:-none}   (leader $(field leader <<<"$st"))"
  done
}

# compute_check runs one computation started on FIRST and checks the
# total on every live node.
compute_check() {
  info "live nodes (${#LIVE[@]}): ${LIVE[*]}"
  mark_logs
  wait_until "/compute accepted by $FIRST" compute "$FIRST" "$N"
  wait_log "TERMINATION_DETECTED" "msg=TERMINATION_DETECTED"
  wait_until "every live node terminated with $WANT" terminated_all
  status_all "${LIVE[@]}"
  info "total $WANT on ${#LIVE[@]} node(s): OK"
}

# after_step waits for the expected membership, shows the neighbors and
# runs a computation.
after_step() {
  wait_until "${#LIVE[@]} member(s) on every live node" members_are "${#LIVE[@]}"
  show_neighbors
  compute_check
}

# remove_live NODE drops NODE from LIVE.
remove_live() {
  local keep=() n
  for n in "${LIVE[@]}"; do [ "$n" = "$1" ] || keep+=("$n"); done
  LIVE=("${keep[@]}")
}

get_ok() { [ -n "$(get "$1" /status)" ]; }
gone() { ! get_ok "$1"; }

step "start: all ${#NODES[@]} nodes"
after_step

# Remove from the last node to the second one: 5 → 1.
how=leave
for ((i = ${#NODES[@]} - 1; i >= 1; i--)); do
  node=${NODES[$i]}
  step "remove $node with /$how"
  mark_logs
  call POST "$node" "/$how" || die "/$how failed"
  HOW[$node]=$how
  remove_live "$node"
  if [ $how = leave ]; then
    wait_until "$node stopped by itself after leaving" gone "$node"
  fi
  wait_until "${#LIVE[@]} member(s) on every live node" members_are "${#LIVE[@]}"
  show_logs "msg=(KILLED|LEAVE_START|NODE_DOWN|NODE_LEFT|ROLLBACK_START|LEADER_ELECTED)"
  show_neighbors
  compute_check
  [ $how = leave ] && how=kill || how=leave
done

# Add them back in the reverse order: 1 → 5.
for ((i = 1; i < ${#NODES[@]}; i++)); do
  node=${NODES[$i]}
  mark_logs
  if [ "${HOW[$node]}" = kill ]; then
    step "add $node back with /revive?via=$FIRST"
    call POST "$node" "/revive?via=$FIRST" || die "/revive failed"
  else
    step "add $node back: start it again on its machine with -join $FIRST"
    start_node "$node" "$FIRST"
    wait_until "API of $node" get_ok "$node"
  fi
  LIVE+=("$node")
  wait_until "${#LIVE[@]} member(s) on every live node" members_are "${#LIVE[@]}"
  show_logs "msg=(REVIVED|JOIN_SENT|NODE_JOINED|JOINED|EDGE_ADDED)"
  show_neighbors
  compute_check
done

step "done: ${#NODES[@]} → 1 → ${#NODES[@]}, every step ended with $WANT solutions"
status_all "${NODES[@]}"
