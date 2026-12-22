#!/usr/bin/env bash
# DEMO: tree7, kill the inner node 8082 (or with "leader" the root 8081: election first): the leader repairs the tree (REPAIR, CONNECT), rollback, still 92
# FAQ: A node in the middle of a tree fails: how is the graph repaired, who computes it, and how does the rollback work?
# TIME: ~60 s (starts its own 7 nodes of topologies/tree7.json)
#
# Runs its own system of seven nodes, so run 99_reset.sh --hard (or
# 00_start.sh) afterwards for the other scenarios. 8082 stays killed, so
# the logs end with the repair and the result; the log viewer shows them
# at https://localhost:8443/?load
#
# Usage: 21_tree_repair.sh [inner|leader]
#   inner   (default) kill 8082: S = {8081, 8084, 8085}, hub 8081
#   leader  kill the root 8081, the leader: 8082 wins the election, has
#           the snapshot (it is the successor), learns the graph from the
#           heartbeats; S = {8082, 8083}, hub 8082
#
# On this machine: 127.0.0.1:8081 … 8087. On the VMs (. .vm/demo.env
# first): the tree with the VMs' addresses, written to
# deploy/topology-tree7.json and copied to every VM; vm1 runs 8081 and
# 8086, vm2 8082, 8084 and 8087, vm3 8083 and 8085 (and the collector),
# so the leader 8081 and its successor 8082 are on different VMs.
set -euo pipefail
MODE=${1:-inner}
case $MODE in inner | leader) ;; *) echo "usage: $0 [inner|leader]" >&2; exit 2 ;; esac
set --

if [ -n "${DEMO_VMS:-}" ]; then
  vmip() { local p; for p in $DEMO_VMS; do [ "${p%%=*}" = "$1" ] && echo "${p#*=}"; done; }
  VM1=$(vmip vm1) VM2=$(vmip vm2) VM3=$(vmip vm3)
  [ -n "$VM1" ] && [ -n "$VM2" ] && [ -n "$VM3" ] || { echo "DEMO_VMS needs vm1, vm2 and vm3" >&2; exit 1; }
  declare -A HOST=([8081]=$VM1 [8086]=$VM1 [8082]=$VM2 [8084]=$VM2 [8087]=$VM2 [8083]=$VM3 [8085]=$VM3)
  export DEMO_TOPOLOGY=deploy/topology-tree7.json
  sed_args=()
  for p in "${!HOST[@]}"; do sed_args+=(-e "s/127\.0\.0\.1:$p/${HOST[$p]}:$p/g"); done
  sed "${sed_args[@]}" topologies/tree7.json >"$DEMO_TOPOLOGY"
  for h in "$VM1" "$VM2" "$VM3"; do
    $SSH "${SSH_USER:-ubuntu}@$h" "cat > chandy-lamport/$DEMO_TOPOLOGY" <"$DEMO_TOPOLOGY" ||
      { echo "cannot copy $DEMO_TOPOLOGY to $h (scripts/vm/up.sh sets the VMs up)" >&2; exit 1; }
  done
  nid() { echo "${HOST[$1]}:$1"; }
else
  export DEMO_TOPOLOGY=topologies/tree7.json
  nid() { echo "127.0.0.1:$1"; }
fi
DEMO_IDS=""
for p in 8081 8082 8083 8084 8085 8086 8087; do DEMO_IDS+="$(nid $p) "; done
export DEMO_IDS=${DEMO_IDS% }
. "$(dirname "$0")/lib_demo.sh"

L=$(nid 8081) V=$(nid 8082) C=$(nid 8083)
A=$(nid 8084) B=$(nid 8085) D=$(nid 8086) E=$(nid 8087)

# show_tree draws the current leader's graph from the top down (tree_view.py).
show_tree() { local l; l=$(leader); st_of "$l" | python3 "$(dirname "$0")/tree_view.py" "$l"; }

# graph_size NODE prints how many nodes NODE has in its /status graph.
graph_size() { st_of "$1" | grep -o '"graph":{[^}]*}' | grep -o '":\[' | wc -l | tr -d ' '; }
# nbs_are NODE ID... succeeds when NODE's neighbors are exactly the IDs.
nbs_are() {
  local n=$1
  shift
  [ "$(neighbors_line "$n" | tr ',' '\n' | tr -d ' ' | sort | tr '\n' ' ')" = "$(printf '%s\n' "$@" | sort | tr '\n' ' ')" ]
}

"$(dirname "$0")/00_start.sh"
if [ "$MODE" = leader ]; then
  demo_begin "21 tree: the leader (root) fails" "The leader fails in a tree: who takes over, how does it learn the graph and repair it?"
else
  demo_begin "21 tree: inner node fails" "A node in the middle of a tree fails: how is the graph repaired, who computes it?"
fi
require_healthy

say "the tree from the leader's graph; every node knows only its neighbors, the leader $L holds the graph"
show_tree
info "graph in /status: leader $L knows $(graph_size "$L") nodes, $A knows $(graph_size "$A")"
check "only the leader holds the whole graph" test "$(graph_size "$L")" = 7 -a "$(graph_size "$A")" = 1

if [ "$MODE" = leader ]; then
  X=$L # killed
  compute_on "$V" 8
  wait_until "work on $X" has_work "$X"
  id=$(snapshot_now "$V")
  info "snapshot $id complete: kept by the leader $X and its successor $V"
  say "POST /kill $X (the leader, root of the tree: neighbors $(neighbors_line "$X"))"
  call POST "$X" /kill
  wait_until "a new leader" has_log "msg=LEADER_ELECTED"
  wait_until "the new leader repaired the tree" has_log "msg=REPAIR_START"
  wait_until "$C connected to the hub $V" has_log "msg=EDGE_ADDED node=$(re "$V") .*with=$(re "$C")"
  wait_until "rolled back" has_log "msg=ROLLBACK_APPLIED"
  events "KILLED|LEADER_DOWN|ELECTION_START|LEADER_ELECTED|NEIGHBOR_DOWN|REPAIR_START|EDGE_ADDED|ROLLBACK_START|KEEPER_SYNC_[A-Z]+" 40

  say "the tree after the repair: 8082 is the leader and the hub, 8083 hangs from it"
  show_tree
  check "new leader: 8082 (the successor)" test "$(leader)" = "$V"
  check "new leader computed S = {8082, 8083}, hub 8082" has_log "msg=REPAIR_START node=$(re "$V") .*hub=$(re "$V")"
  check "$V → 8083, 8084, 8085" nbs_are "$V" "$C" "$A" "$B"
  check "$C → 8082, 8086, 8087" nbs_are "$C" "$V" "$D" "$E"
  check "rollback to snapshot $id by $V" has_log "msg=ROLLBACK_START node=$(re "$V") .*snapshot=$id "
else
  X=$V # killed
  compute_on "$L" 8
  wait_until "work on $X" has_work "$X"
  id=$(snapshot_now "$L")
  info "snapshot $id complete: the rollback will go back to it"
  say "POST /kill $X (inner node: neighbors $(neighbors_line "$X"))"
  call POST "$X" /kill
  wait_until "the leader repaired the tree" has_log "msg=REPAIR_START"
  wait_until "$A and $B connected to the hub" has_log "msg=EDGE_ADDED node=$(re "$L") .*with=$(re "$B")"
  wait_until "rolled back" has_log "msg=ROLLBACK_APPLIED"
  events "KILLED|NODE_DOWN|NEIGHBOR_DOWN|REPAIR_START|REPAIR_RECV|EDGE_ADDED|ROLLBACK_START|ROLLBACK_APPLIED" 30

  say "the tree after the repair: 8084 and 8085 hang from the hub 8081"
  show_tree
  check "leader computed S = {8081, 8084, 8085}, hub 8081" has_log "msg=REPAIR_START node=$(re "$L") .*hub=$(re "$L")"
  check "$A → $L" nbs_are "$A" "$L"
  check "$B → $L" nbs_are "$B" "$L"
  check "$L → 8083, 8084, 8085" nbs_are "$L" "$C" "$A" "$B"
  check "rollback to snapshot $id" has_log "msg=ROLLBACK_START .*snapshot=$id "
fi

wait_total 92
check "92 on the 6 live nodes" all_total 92 $(live_nodes)
info "$X stays killed; logs: https://localhost:8443/?load ; then scripts/demo/99_reset.sh --hard"
