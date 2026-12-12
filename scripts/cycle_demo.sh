#!/usr/bin/env bash
# Cycle in the work distribution: on a ring of three nodes A - B - C - A
# work can go round, A → B → C → A, each node handing on boards it got
# from the one before. The demo shows such a cycle from the logs, ordered
# by the Lamport clock, and that it does no harm: the boards are handed
# on, never copied, so the total stays right.
#
# Usage: scripts/cycle_demo.sh <A> <B> <C>
#   e.g. scripts/cycle_demo.sh 127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083
# The three nodes must be neighbors of each other: start them with
# topologies/ring3.json (scripts/run.sh topologies/ring3.json) or, on
# three VMs, deploy/topology-ring3-3vm.json. The logs are read from
# LOG_DIR (lib.sh), so the nodes may run on different machines.
#
# How it is provoked: the computation starts on A, so all work is first
# at A and must be stolen from there. B and C get a send delay (setDelay,
# DELAY, default 300ms): their TASKs are on the way while the others go
# on asking, so work keeps moving between all three. Who asks whom is the
# node's own random choice of a neighbor, which REST cannot set, so the
# order of the WORK_REQUESTs is not fixed: the script finds the cycle in
# the logs and, if a computation had none, runs another one (MAX_RUNS,
# default 5); on three nodes the first one practically always has it.
# Every computation must end with the right total.
#
# Environment: N (board size, default 6: 4 solutions), DELAY, MAX_RUNS,
# TIMEOUT (seconds per wait, default 600), LOG_DIR.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

need_nodes 3 "$@"
A=$1 B=$2 C=$3
NODES=("$A" "$B" "$C")
N=${N:-6}
DELAY=${DELAY:-300ms}
MAX_RUNS=${MAX_RUNS:-5}
WANT=$(expected "$N")

# neighbors_of NODE prints the neighbors NODE reports, one per line.
neighbors_of() {
  get "$1" /status | grep -o '"neighbors":\[[^]]*\]' | cut -d: -f2- | tr -d '"[]' | tr ',' '\n'
}

# terminated_all succeeds when every node has the computation ended
# with the expected total.
terminated_all() {
  local node st
  for node in "${NODES[@]}"; do
    st=$(get "$node" /status)
    [ "$(field terminated <<<"$st")" = "true" ] && [ "$(field totalSolutions <<<"$st")" = "$WANT" ] || return 1
  done
}

# Delays back to 0 at the end, also when a wait fails.
reset_delays() {
  local node
  for node in "$B" "$C"; do
    api POST "$node" "/setDelay?send=0s&recv=0s&jitter=0s" >/dev/null || true
  done
}

step "the three nodes form a ring"
for x in "${NODES[@]}"; do
  for y in "${NODES[@]}"; do
    [ "$x" = "$y" ] && continue
    neighbors_of "$x" | grep -qx -- "$y" ||
      die "$y is not a neighbor of $x: start the three nodes with topologies/ring3.json (or deploy/topology-ring3-3vm.json)"
  done
done
status_all "${NODES[@]}"

step "B and C send with a delay of $DELAY"
trap reset_delays EXIT
call POST "$B" "/setDelay?send=$DELAY" || die "setDelay failed"
call POST "$C" "/setDelay?send=$DELAY" || die "setDelay failed"

found=""
for ((run = 1; run <= MAX_RUNS; run++)); do
  step "computation $run: N=$N started on A ($A), expected total $WANT"
  mark_logs
  wait_until "/compute accepted by $A" compute "$A" "$N"
  wait_log "TERMINATION_DETECTED" "msg=TERMINATION_DETECTED"
  wait_until "every node terminated with $WANT" terminated_all
  status_all "${NODES[@]}"
  info "total $WANT on all three nodes: OK"

  step "work handed on in computation $run, in Lamport order (lc)"
  chain=$(new_logs "msg=TASK_(SENT|RECV) " | by_lc)
  info "$(grep -c 'msg=TASK_SENT' <<<"$chain") TASKs with boards; the first 30 events:"
  head -n 30 <<<"$chain" | sed -E 's/^msg=(TASK_[A-Z]+) node=([^ ]+) lc=([0-9]+) /      lc=\3  \2  \1  /'
  if cycle=$(by_lc <<<"$chain" | find_cycle "$A" "$B" "$C"); then
    found=$run
    step "a cycle of work around the ring (computation $run)"
    printf '%s\n' "$cycle"
    info "each TASK was sent after its sender had received the one before (Lamport times on that node),"
    info "so boards went round the ring; they were handed on, not copied: the total stayed $WANT."
    break
  fi
  info "no cycle in this computation (the neighbors to ask are chosen at random): again"
done

[ -n "$found" ] || die "no cycle of work in $MAX_RUNS computations (try a larger N or DELAY)"
step "done"
