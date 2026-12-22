#!/usr/bin/env bash
# DEMO: general topology through the REST API: 5 lone nodes build a graph with POST /join, then /leave, /kill (repair + rollback), /revive and /join again
# FAQ: How do you handle a general topology? Build it and reduce it through the REST API.
# TIME: ~2 min
#
# Every node starts alone (only -id: no topology file, no neighbors), so
# the whole graph comes from the REST API:
#   build    POST /join?via=<previous node> on nodes 2..5; via may be any
#            member, it passes the JOIN to the leader, which picks the
#            neighbors: via and the member with the fewest edges. The
#            result has cycles: a general graph, not a tree or a ring.
#   reduce   POST /leave (work handed over, the leader repairs the graph,
#            no rollback), then POST /kill during a computation (failure:
#            repair and rollback to the last snapshot, still 92).
#   grow     POST /revive?via=<leader> on the killed node; the node that
#            left starts alone again and gets POST /join.
# After every step: the leader's graph (it alone holds it) and every
# node's neighbors (each knows only its own), then a computation.
# The topology no longer matches the file afterwards: run
# scripts/demo/99_reset.sh --hard before the other scenarios.
# Works on this machine and on the VMs (. .vm/demo.env first).
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "22 topology through REST: build and reduce" "How do you handle a general topology? Build it and reduce it through the REST API."

port() { echo "${1##*:}"; }

# start_alone ID starts node ID with only -id: a system of its own.
start_alone() {
  local n=$1 name=${1//:/_}
  if [ -z "$DEMO_VM" ]; then
    # shellcheck disable=SC2086 # NODE_FLAGS is a list of flags
    bin/node ${NODE_FLAGS:-} -id "$n" >>"logs/$name.out" 2>>"logs/$name.err" &
    echo $! >>logs/pids
  else
    on_host "${n%:*}" "cd $REMOTE_DIR && set -a && . ./.env && set +a && mkdir -p logs && export STEP_INTERVAL=$STEP_INTERVAL && { nohup bin/node ${NODE_FLAGS:-} -id '$n' >>logs/$name.out 2>&1 </dev/null & }" ||
      die "cannot start $n over ssh (scripts/vm/up.sh sets the VMs up)"
  fi
}

# alone ID succeeds when ID runs as the only member and its own leader.
alone() { [ "$(members "$1")" = 1 ] && [ "$(st_of "$1" | field leader)" = "$1" ]; }

# joined K succeeds when the first K nodes all know K members and a leader.
joined() {
  local k=$1 i
  for ((i = 0; i < k; i++)); do
    [ "$(members "${IDS[$i]}")" = "$k" ] && [ -n "$(st_of "${IDS[$i]}" | field leader)" ] || return 1
  done
}

# show_graph prints the leader's graph as edges between ports.
show_graph() {
  st_of "$(leader)" | python3 -c '
import json, sys
g = json.load(sys.stdin)["graph"]
p = lambda x: x.rsplit(":", 1)[1]
e = sorted({tuple(sorted((p(a), p(b)))) for a, nbs in g.items() for b in (nbs or [])})
print("    leader graph: %d nodes, %d edges:  %s" % (len(g), len(e), "  ".join(a + "-" + b for a, b in e)))'
}

# step_done shows the graph and the neighbors and checks a computation.
step_done() {
  show_graph
  show_neighbors
  compute_on "$L" 5 >/dev/null
  wait_total 10 >/dev/null
  check "N=5: 10 solutions on $(live_nodes | wc -l | tr -d ' ') nodes" all_total 10 $(live_nodes)
}

# --- every node alone ---------------------------------------------------------

say "every node starts alone: only -id, no topology file, no neighbors"
stop_nodes
purge_queues
if compgen -G "$LOG_DIR/*.log" >/dev/null; then
  arch="$LOG_DIR/archive-$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$arch" && mv "$LOG_DIR"/*.log "$arch"/
  info "old logs moved to $arch"
fi
rm -f "$DEMO_STATE"
[ -n "$DEMO_VM" ] || go build -o bin/node ./cmd/node
mark_logs
for n in "${IDS[@]}"; do start_alone "$n"; done
for n in "${IDS[@]}"; do wait_until "$n alone, its own leader" alone "$n" >/dev/null; done
show_neighbors
check "${#IDS[@]} separate systems of one node" true

# --- build ---------------------------------------------------------------------

L=${IDS[0]}
for ((i = 1; i < ${#IDS[@]}; i++)); do
  n=${IDS[$i]} via=${IDS[$((i - 1))]}
  say "POST /join?via=$(port "$via") on $(port "$n")"
  call POST "$n" "/join?via=$via"
  wait_until "$((i + 1)) members on the joined nodes" joined $((i + 1)) >/dev/null
  show_graph
done
events "NODE_JOINED|EDGE_ADDED" 20
show_neighbors
check "one system of ${#IDS[@]} nodes, leader $(port "$(leader)")" members_all ${#IDS[@]}
check "the leader holds the graph, the others only their neighbors" test "$(st_of "${IDS[1]}" | grep -o '"graph":{[^}]*}' | grep -o '":\[' | wc -l | tr -d ' ')" = 1
compute_on "$L" 8
wait_total 92 >/dev/null
check "N=8: 92 on the built topology" all_total 92 $(live_nodes)

# --- reduce: leave -------------------------------------------------------------

G=${IDS[$((${#IDS[@]} - 1))]} # the last one: leaves
K=${IDS[2]}                    # a node with many edges: killed
mark_logs
say "POST /leave on $(port "$G"): work handed over, the leader repairs the graph, no rollback"
call POST "$G" /leave
wait_until "$(port "$G") gone" bash -c "! curl -s --max-time 2 http://$G/status >/dev/null" >/dev/null
wait_until "$((${#IDS[@]} - 1)) members" members_all $((${#IDS[@]} - 1)) >/dev/null
wait_until "the repair" has_log "msg=REPAIR_START .*dead=\[$(re "$G")\]"
events "LEAVE_START|NODE_LEFT|REPAIR_START|EDGE_ADDED" 12
step_done

# --- reduce: kill during a computation -----------------------------------------

mark_logs
say "POST /kill on $(port "$K") during a computation: failure, repair and rollback"
compute_on "$L" 8
wait_until "work on $(port "$K")" has_work "$K"
id=$(snapshot_now "$L")
info "snapshot $id complete"
call POST "$K" /kill
wait_until "failure detected, repaired and rolled back" has_log "msg=ROLLBACK_APPLIED"
wait_until "the repair" has_log "msg=REPAIR_START .*dead=\[$(re "$K")\]"
events "KILLED|NODE_DOWN|REPAIR_START|EDGE_ADDED|ROLLBACK_START" 14
wait_total 92 >/dev/null
check "N=8: still 92 after the failure" all_total 92 $(live_nodes)
check "rollback to snapshot $id" has_log "msg=ROLLBACK_START .*snapshot=$id "
show_graph
show_neighbors

# --- grow again ----------------------------------------------------------------

mark_logs
say "POST /revive?via=$(port "$L") on $(port "$K"): a new incarnation joins, the leader picks its neighbors"
call POST "$K" "/revive?via=$L"
wait_until "$((${#IDS[@]} - 1)) members" members_all $((${#IDS[@]} - 1)) >/dev/null
step_done

mark_logs
say "$(port "$G") starts alone again, then POST /join?via=$(port "$K")"
start_alone "$G"
wait_until "$(port "$G") alone" alone "$G" >/dev/null
call POST "$G" "/join?via=$K"
wait_until "${#IDS[@]} members" members_all ${#IDS[@]} >/dev/null
events "REVIVED|NODE_JOINED|EDGE_ADDED" 12
step_done
check "the system is whole again: ${#IDS[@]} nodes" members_all ${#IDS[@]}
info "the topology no longer matches the file: scripts/demo/99_reset.sh --hard before other scenarios"
