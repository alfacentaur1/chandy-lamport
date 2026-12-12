#!/usr/bin/env bash
# DEMO: a new process joins with -join: the leader picks its neighbors (CONNECT), it gets the members and the computation
# FAQ: How does a node join, who chooses its neighbors?
# TIME: ~15 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "11 join" "How does a node join, who chooses its neighbors?"
require_healthy
V=${IDS[4]}
L=$(leader)
say "setup: $V leaves"
api POST "$V" /leave >/dev/null
wait_until "$V gone" bash -c "! curl -s http://$V/status >/dev/null" >/dev/null
wait_until "$((${#IDS[@]} - 1)) members" members_all $((${#IDS[@]} - 1)) >/dev/null
mark_logs
say "start $V with -join $L"
start_node "$V" "$L"
wait_until "${#IDS[@]} members" members_all "${#IDS[@]}"
events "JOIN_SENT|NODE_JOINED|EDGE_ADDED|JOINED" 10
info "$V → $(neighbors_line "$V")   (chosen by the leader: via and the node with the fewest neighbors)"
compute_on "$V" 6
wait_total 4
check "the leader added it (NODE_JOINED)" has_log "msg=NODE_JOINED node=$(re "$L") .*node=$(re "$V")"
check "4 solutions on all ${#IDS[@]} nodes" all_total 4 "${IDS[@]}"
